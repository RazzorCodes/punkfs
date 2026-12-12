//! FUSE adapter. Request handling delegates backing operations to the store.

#[cfg(test)]
use crate::filesystem::ops::helpers;
use crate::filesystem::ops::{dir, file, lookup, meta, misc};

use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::SystemTime;

use fuser::FileHandle;
use fuser::Filesystem;
use fuser::INodeNo;
use fuser::MountOption;
use fuser::ReplyAttr;
use fuser::Request;

use crate::filesystem::ops::error::{OpError, OpResult};
use crate::store::{CreateEntry, FileDescription, StoreApi};

#[derive(Default)]
struct OpenDescriptions {
    next: AtomicU64,
    files: Mutex<HashMap<u64, (INodeNo, Arc<FileDescription>)>>,
}

/// The `fs` itself: implements the fuser `Filesystem` trait below.
///
/// The store owns the catalog and backing routing. Each callback uses an
/// operation-local view with a fresh correlation context, passed explicitly
/// to the operation helpers and store methods. Tests can inject a mock store.
pub struct Fs {
    /// Shared store; callbacks never bind their context into the store.
    pub(crate) store: Arc<dyn StoreApi>,
    pub(crate) context: crate::telemetry::OperationContext,
    completion: Option<crate::telemetry::Completion>,
    descriptions: Arc<OpenDescriptions>,
    shared_root: Option<Arc<std::fs::File>>,
    route_console: bool,
}

/// FUSE mount configuration. Construct the store before mounting so its
/// local backing, if any, is pinned before the kernel covers the directory.
pub struct MountOptions {
    pub store: Arc<dyn StoreApi>,
    /// Opt-in console diagnostics. These include file and directory names.
    pub route_console: bool,
    /// Allow other local users through FUSE, subject to kernel DAC checks.
    pub allow_other: bool,
}

impl MountOptions {
    pub fn new(store: Arc<dyn StoreApi>) -> Self {
        Self {
            store,
            route_console: false,
            allow_other: false,
        }
    }
}

impl Fs {
    /// Bind a fresh ingress identity to this FUSE callback and all its store work.
    fn for_operation(&self, req: &Request) -> Self {
        let completion = crate::telemetry::Completion::start();
        Self {
            store: self.store.clone(),
            descriptions: self.descriptions.clone(),
            shared_root: self.shared_root.clone(),
            context: crate::telemetry::OperationContext::for_actor(
                self.store.node_id(),
                req.uid(),
                req.gid(),
            )
            .capture_subject(completion.is_some()),
            completion,
            route_console: self.route_console,
        }
    }

    pub(crate) fn complete(
        &self,
        op: &'static str,
        errno: Option<fuser::Errno>,
        bytes: Option<usize>,
    ) {
        if let Some(completion) = &self.completion {
            completion.finish(
                &self.context,
                "fuse",
                op,
                self.store.node_id(),
                if errno.is_some() { "error" } else { "ok" },
                |event| {
                    event.errno = errno.map(|e| e.code());
                    event.bytes = bytes.map(|b| b as u64);
                },
            );
        }
    }

    fn xattr_path(&self, ino: INodeNo) -> Result<String, crate::StoreError> {
        let entry = self
            .store
            .catalog_inode_in(&self.context, ino.0)?
            .ok_or(crate::StoreError::NotFound)?;
        crate::filesystem::ops::helpers::observe_entry(&self.context, &entry);
        Ok(entry.path)
    }

    pub(crate) fn open_description(&self, inode: INodeNo, flags: i32) -> OpResult<FileHandle> {
        let description = self
            .store
            .open_file_in(&self.context, inode.0, flags)
            .map_err(|err| match OpError::from(err) {
                // ENOSYS can tell FUSE to skip future OPEN requests entirely.
                // An old owner must fail this open, not disable descriptors.
                OpError::Unsupported | OpError::Local(libc::ENOSYS) => {
                    OpError::Local(libc::EOPNOTSUPP)
                }
                err => err,
            })?;
        Ok(self.retain_description(inode, description))
    }

    fn retain_description(&self, inode: INodeNo, description: FileDescription) -> FileHandle {
        // Directory handles use zero; regular-file handles are per open.
        self.observe_handle(&description);
        let fh = self.descriptions.next.fetch_add(1, Ordering::Relaxed) + 1;
        self.descriptions
            .files
            .lock()
            .unwrap()
            .insert(fh, (inode, Arc::new(description)));
        FileHandle(fh)
    }

    pub(crate) fn description(
        &self,
        inode: INodeNo,
        fh: FileHandle,
    ) -> OpResult<Arc<FileDescription>> {
        let file = self
            .descriptions
            .files
            .lock()
            .unwrap()
            .get(&fh.0)
            .filter(|(opened_inode, _)| *opened_inode == inode)
            .map(|(_, file)| file.clone())
            .ok_or(OpError::Local(libc::EBADF))?;
        self.observe_handle(&file);
        Ok(file)
    }

    fn observe_handle(&self, file: &FileDescription) {
        if self.completion.is_some() {
            let (node, path, guid) = file.opened_identity();
            self.context.observe_object(path, guid, node);
        }
    }

    pub(crate) fn release_description(&self, inode: INodeNo, fh: FileHandle) -> OpResult<()> {
        let file = {
            let mut files = self.descriptions.files.lock().unwrap();
            if files
                .get(&fh.0)
                .is_none_or(|(opened_inode, _)| *opened_inode != inode)
            {
                return Err(OpError::Local(libc::EBADF));
            }
            files.remove(&fh.0).expect("checked handle").1
        };
        self.observe_handle(&file);
        self.close_description(&file)
    }

    fn close_description(&self, file: &FileDescription) -> OpResult<()> {
        file.release(&self.context).map_err(|err| {
            if let Some(logger) = crate::telemetry::global() {
                let mut event = crate::telemetry::Event::new(
                    crate::telemetry::Severity::Warning,
                    "filesystem.handle",
                    "owner descriptor release failed",
                );
                event.operation = Some("release".into());
                logger.emit_in(&self.context, event);
            }
            OpError::from(err)
        })
    }

    /// Report the selected cached owner; directories are labeled as merged
    /// because their namespace can have multiple contributors.
    pub(crate) fn log_route(&self, operation: &str, inode: u64) {
        if !self.route_console {
            return;
        }
        let ctx = &self.context;
        let Some(logger) = crate::telemetry::global() else {
            return;
        };
        if !logger.enabled(crate::telemetry::Severity::Info) {
            return;
        }
        let Ok(Some(entry)) = self.store.catalog_inode_in(ctx, inode) else {
            return;
        };
        let conflict = self.store.has_conflict(&entry.path);
        let directory = entry.kind == crate::core::types::FsEntryKind::Directory;
        let (owner, location) = if conflict {
            ("unresolved", "conflict")
        } else if directory || entry.node_id.is_empty() {
            ("multiple", "merged")
        } else if self.store.has_local_backing() && entry.node_id == self.store.node_id() {
            (entry.node_id.as_str(), "local")
        } else {
            (entry.node_id.as_str(), "remote")
        };
        let message = format!(
            "{operation} {:?}: node={owner:?} location={location}{}",
            entry.path,
            if directory {
                " (directory; may merge nodes)"
            } else {
                ""
            }
        );
        let mut event = crate::telemetry::Event::new(
            crate::telemetry::Severity::Info,
            "filesystem.route",
            message,
        );
        event.operation = Some(operation.into());
        event.console = true;
        event
            .fields
            .insert("path".into(), serde_json::json!(entry.path));
        event
            .fields
            .insert("node_id".into(), serde_json::json!(owner));
        event
            .fields
            .insert("location".into(), serde_json::json!(location));

        logger.emit_in(ctx, event);
    }

    fn log_child_route(&self, operation: &str, parent: u64, name: &std::ffi::OsStr) {
        if !self.route_console
            || !crate::telemetry::global()
                .is_some_and(|l| l.enabled(crate::telemetry::Severity::Info))
        {
            return;
        }
        if let Ok(parent) =
            crate::filesystem::ops::helpers::path_of(self.store.as_ref(), &self.context, parent)
            && let Ok(path) = crate::filesystem::ops::helpers::child_path(&parent, name)
            && let Ok(Some(entry)) = self.store.catalog_path_in(&self.context, &path)
        {
            self.log_route(operation, entry.inode);
        }
    }

    /// Build an `Fs` over an arbitrary store implementation.
    ///
    /// Used by the unit tests (with `crate::store::mock::MockStore`) to
    /// drive the op modules against a catalog with no server behind it.
    #[cfg(test)]
    pub(crate) fn with_store(store: Box<dyn StoreApi>) -> Self {
        Fs {
            store: Arc::from(store),
            shared_root: None,
            descriptions: Arc::default(),
            context: crate::telemetry::OperationContext::new(),
            completion: None,
            route_console: false,
        }
    }

    /// Attributes of `inode`, as served to the kernel.
    #[cfg(test)]
    pub(crate) fn attr_for(&self, inode: u64, uid: u32, gid: u32) -> Option<fuser::FileAttr> {
        helpers::attr_for(self.store.as_ref(), inode, uid, gid)
    }

    /// The merged catalog has a synthetic root. For shared mounts, let the
    /// covered directory control access, including changes made via a backing fd.
    pub(crate) fn mount_attr(&self, mut attr: fuser::FileAttr) -> OpResult<fuser::FileAttr> {
        use std::os::unix::fs::MetadataExt;
        if attr.ino == INodeNo::ROOT
            && let Some(root) = &self.shared_root
        {
            let stat = root
                .metadata()
                .map_err(|e| OpError::Local(e.raw_os_error().unwrap_or(libc::EIO)))?;
            attr.uid = stat.uid();
            attr.gid = stat.gid();
            attr.perm = (stat.mode() & 0o7777) as u16;
        }
        Ok(attr)
    }

    /// Mount a configured store. The returned session owns the FUSE mount.
    pub fn mount(
        mountpoint: &Path,
        options: MountOptions,
    ) -> Result<fuser::BackgroundSession, Box<dyn std::error::Error>> {
        use std::os::unix::fs::OpenOptionsExt;
        let mut cfg = fuser::Config::default();
        cfg.mount_options.push(MountOption::FSName("punkfs".into()));
        let shared_root = if options.allow_other {
            cfg.acl = fuser::SessionACL::All;
            cfg.mount_options.extend([
                MountOption::DefaultPermissions,
                MountOption::NoSuid,
                MountOption::NoDev,
            ]);
            Some(Arc::new(
                std::fs::File::options()
                    .read(true)
                    .custom_flags(libc::O_PATH | libc::O_DIRECTORY)
                    .open(mountpoint)?,
            ))
        } else {
            None
        };
        let fs = Self {
            shared_root,
            store: options.store,
            descriptions: Arc::default(),
            context: crate::telemetry::OperationContext::new(),
            completion: None,
            route_console: options.route_console,
        };
        Ok(fuser::spawn_mount(fs, mountpoint, &cfg)?)
    }
}

fn has_direct_mmap_writeback() -> bool {
    // Linux 6.6–6.8 advertise the flag but don't register a writable
    // direct-I/O mapping for normal FUSE page writeback. Require both the
    // newer writeback path and the negotiated bit, not the bit alone.
    std::fs::read_to_string("/proc/sys/kernel/osrelease")
        .ok()
        .and_then(|release| {
            let mut parts = release.trim().split(['.', '-']);
            let major = parts.next()?.parse::<u32>().ok()?;
            let minor = parts.next()?.parse::<u32>().ok()?;
            Some((major, minor) >= (6, 9))
        })
        .unwrap_or(false)
}

/// The single `impl Filesystem for Fs`. Every method delegates to the free
/// function of the same name in its op module.
impl Filesystem for Fs {
    fn init(&mut self, req: &Request, config: &mut fuser::KernelConfig) -> std::io::Result<()> {
        let operation = self.for_operation(req);
        // If unavailable, the kernel uses a separate SETATTR for O_TRUNC.
        let _ = config.add_capabilities(fuser::InitFlags::FUSE_ATOMIC_O_TRUNC);
        // Keep ordinary writes direct but allow shared mappings on kernels
        // that can write their dirty pages back separately.
        let mmap = has_direct_mmap_writeback()
            && config
                .add_capabilities(fuser::InitFlags::FUSE_DIRECT_IO_ALLOW_MMAP)
                .is_ok();
        if let Some(logger) =
            crate::telemetry::global().filter(|l| l.enabled(crate::telemetry::Severity::Debug))
        {
            let mut event = crate::telemetry::Event::new(
                crate::telemetry::Severity::Debug,
                "filesystem.mount",
                "FUSE shared mapping capability negotiation completed",
            );
            event.operation = Some("init".into());
            event
                .fields
                .insert("direct_io_allow_mmap".into(), serde_json::json!(mmap));
            logger.emit_in(&operation.context, event);
        }
        operation.complete("init", None, None);
        Ok(())
    }

    fn destroy(&mut self) {
        let timer = crate::telemetry::Completion::start();
        let remaining = std::mem::take(&mut *self.descriptions.files.lock().unwrap());
        let mut error = None;
        for (_, (_, file)) in remaining {
            if let Err(e) = self.close_description(&file) {
                error = Some(e.errno().code());
            }
        }
        if let Some(t) = timer {
            t.finish(
                &self.context,
                "fuse",
                "destroy",
                self.store.node_id(),
                if error.is_some() { "error" } else { "ok" },
                |f| f.errno = error,
            );
        }
    }

    // lookup.rs
    /// Resolve `name` (a child of directory `parent`) to an inode and its
    /// attrs. Triggered by every stat-like call and as the first half of
    /// any path-based access. Delegates to `lookup::lookup`.
    fn lookup(
        &self,
        req: &Request,
        parent: INodeNo,
        name: &std::ffi::OsStr,
        reply: fuser::ReplyEntry,
    ) {
        let operation = self.for_operation(req);
        lookup::lookup(&operation, req, parent, name, reply);
    }

    /// Answer with the attributes of `ino` (stat). Delegates to
    /// `lookup::getattr`.
    fn getattr(&self, req: &Request, ino: INodeNo, fh: Option<FileHandle>, reply: ReplyAttr) {
        let operation = self.for_operation(req);
        lookup::getattr(&operation, req, ino, fh, reply);
    }

    // dir.rs
    /// Begin a directory read session; `fh` returned is passed to later
    /// `readdir` calls. Delegates to `dir::opendir`.
    fn opendir(
        &self,
        req: &Request,
        ino: INodeNo,
        flags: fuser::OpenFlags,
        reply: fuser::ReplyOpen,
    ) {
        let operation = self.for_operation(req);
        dir::opendir(&operation, req, ino, flags, reply);
    }

    /// List the contents of the directory `ino`, starting at `offset`
    /// (an index previously returned by `reply.add`; the kernel calls us
    /// repeatedly until we send an empty batch). Delegates to
    /// `dir::readdir`.
    fn readdir(
        &self,
        req: &Request,
        ino: INodeNo,
        fh: FileHandle,
        offset: u64,
        reply: fuser::ReplyDirectory,
    ) {
        let operation = self.for_operation(req);
        dir::readdir(&operation, req, ino, fh, offset, reply);
    }

    // file.rs
    /// Open a file; the returned `fh` is passed to `read`/`write`/etc.
    /// Delegates to `file::open`.
    fn open(&self, req: &Request, ino: INodeNo, flags: fuser::OpenFlags, reply: fuser::ReplyOpen) {
        let operation = self.for_operation(req);
        operation.log_route("open", ino.0);
        file::open(&operation, req, ino, flags, reply);
    }

    /// Read up to `size` bytes of file `ino` starting at byte `offset`.
    /// Delegates to `file::read`.
    fn read(
        &self,
        req: &Request,
        ino: INodeNo,
        fh: FileHandle,
        offset: u64,
        size: u32,
        flags: fuser::OpenFlags,
        lock_owner: Option<fuser::LockOwner>,
        reply: fuser::ReplyData,
    ) {
        let operation = self.for_operation(req);
        operation.log_route("read", ino.0);
        file::read(
            &operation, req, ino, fh, offset, size, flags, lock_owner, reply,
        );
    }

    /// Write `data` into file `ino` at byte `offset`. Delegates to
    /// `file::write`.
    fn write(
        &self,
        req: &Request,
        ino: INodeNo,
        fh: FileHandle,
        offset: u64,
        data: &[u8],
        write_flags: fuser::WriteFlags,
        flags: fuser::OpenFlags,
        lock_owner: Option<fuser::LockOwner>,
        reply: fuser::ReplyWrite,
    ) {
        let operation = self.for_operation(req);
        operation.log_route("write", ino.0);
        file::write(
            &operation,
            req,
            ino,
            fh,
            offset,
            data,
            write_flags,
            flags,
            lock_owner,
            reply,
        );
    }

    /// Called on every `close()` of an open file (may be several times
    /// per `open` due to `dup`/fork). Delegates to `file::flush`.
    fn flush(
        &self,
        req: &Request,
        ino: INodeNo,
        fh: FileHandle,
        lock_owner: fuser::LockOwner,
        reply: fuser::ReplyEmpty,
    ) {
        let operation = self.for_operation(req);
        file::flush(&operation, req, ino, fh, lock_owner, reply);
    }

    /// Called exactly once per `open`, when the last reference to the
    /// file goes away. Delegates to `file::release`.
    fn release(
        &self,
        req: &Request,
        ino: INodeNo,
        fh: FileHandle,
        flags: fuser::OpenFlags,
        lock_owner: Option<fuser::LockOwner>,
        flush: bool,
        reply: fuser::ReplyEmpty,
    ) {
        let operation = self.for_operation(req);
        file::release(&operation, req, ino, fh, flags, lock_owner, flush, reply);
    }

    /// Flush file contents to stable storage (`fsync`/`fdatasync`):
    /// `datasync` true means skip metadata. Delegates to `file::fsync`.
    fn fsync(
        &self,
        req: &Request,
        ino: INodeNo,
        fh: FileHandle,
        datasync: bool,
        reply: fuser::ReplyEmpty,
    ) {
        let operation = self.for_operation(req);
        operation.log_route("fsync", ino.0);
        file::fsync(&operation, req, ino, fh, datasync, reply);
    }

    // meta.rs
    /// Change attributes of `ino` — chmod/chown/truncate/utimens all
    /// land here; whichever `Option`s are `Some` are the requested
    /// changes. Delegates to `meta::setattr`.
    fn setattr(
        &self,
        req: &Request,
        ino: INodeNo,
        mode: Option<u32>,
        uid: Option<u32>,
        gid: Option<u32>,
        size: Option<u64>,
        atime: Option<fuser::TimeOrNow>,
        mtime: Option<fuser::TimeOrNow>,
        ctime: Option<SystemTime>,
        fh: Option<FileHandle>,
        crtime: Option<SystemTime>,
        chgtime: Option<SystemTime>,
        bkuptime: Option<SystemTime>,
        flags: Option<fuser::BsdFileFlags>,
        reply: ReplyAttr,
    ) {
        let operation = self.for_operation(req);
        operation.log_route("setattr", ino.0);
        meta::setattr(
            &operation, req, ino, mode, uid, gid, size, atime, mtime, ctime, fh, crtime, chgtime,
            bkuptime, flags, reply,
        );
    }

    /// Remove the file `name` inside `parent`. Delegates to
    /// `meta::unlink`.
    fn unlink(
        &self,
        req: &Request,
        parent: INodeNo,
        name: &std::ffi::OsStr,
        reply: fuser::ReplyEmpty,
    ) {
        let operation = self.for_operation(req);
        operation.log_child_route("unlink", parent.0, name);
        meta::unlink(&operation, req, parent, name, reply);
    }

    /// Remove the empty directory `name` inside `parent`. Delegates to
    /// `meta::rmdir`.
    fn rmdir(
        &self,
        req: &Request,
        parent: INodeNo,
        name: &std::ffi::OsStr,
        reply: fuser::ReplyEmpty,
    ) {
        let operation = self.for_operation(req);
        operation.log_child_route("rmdir", parent.0, name);
        meta::rmdir(&operation, req, parent, name, reply);
    }

    /// Rename/move `parent/name` to `newparent/newname` (`mv`).
    /// Delegates to `meta::rename`.
    fn rename(
        &self,
        req: &Request,
        parent: INodeNo,
        name: &std::ffi::OsStr,
        newparent: INodeNo,
        newname: &std::ffi::OsStr,
        flags: fuser::RenameFlags,
        reply: fuser::ReplyEmpty,
    ) {
        let operation = self.for_operation(req);
        operation.log_child_route("rename", parent.0, name);
        meta::rename(
            &operation, req, parent, name, newparent, newname, flags, reply,
        );
    }

    /// Report the filesystem's overall stats (free space, inodes):
    /// backs `df`. Delegates to `meta::statfs`.
    fn statfs(&self, req: &Request, ino: INodeNo, reply: fuser::ReplyStatfs) {
        let operation = self.for_operation(req);
        meta::statfs(&operation, req, ino, reply);
    }

    fn create(
        &self,
        req: &Request,
        parent: INodeNo,
        name: &std::ffi::OsStr,
        mode: u32,
        umask: u32,
        flags: i32,
        reply: fuser::ReplyCreate,
    ) {
        let operation = self.for_operation(req);
        let result: OpResult<_> = (|| {
            let path = helpers_for_create::path(
                operation.store.as_ref(),
                &operation.context,
                parent.0,
                name,
            )?;
            let (inode, description) =
                operation
                    .store
                    .create_file_in(&operation.context, &path, mode & !umask, flags)?;
            let attr = crate::filesystem::ops::helpers::attr_or_not_found(
                operation.store.as_ref(),
                &operation.context,
                inode,
                req.uid(),
                req.gid(),
            )?;
            let fh = operation.retain_description(attr.ino, description);
            Ok((attr, fh))
        })();
        match result {
            Ok((attr, fh)) => {
                operation.log_route("create", attr.ino.0);
                operation.complete("create", None, None);
                reply.created(
                    &crate::TIMEOUT,
                    &attr,
                    fuser::Generation(0),
                    fh,
                    file::open_reply_flags(flags),
                );
            }
            Err(e) => {
                let errno = e.errno();
                operation.complete("create", Some(errno), None);
                reply.error(errno)
            }
        }
    }

    fn mkdir(
        &self,
        req: &Request,
        parent: INodeNo,
        name: &std::ffi::OsStr,
        mode: u32,
        umask: u32,
        reply: fuser::ReplyEntry,
    ) {
        let operation = self.for_operation(req);
        let result = helpers_for_create::entry(
            &operation,
            req,
            parent.0,
            name,
            CreateEntry::Directory {
                mode: mode & !umask,
            },
        );
        match result {
            Ok(attr) => {
                operation.log_route("mkdir", attr.ino.0);
                operation.complete("mkdir", None, None);
                reply.entry(&crate::TIMEOUT, &attr, fuser::Generation(0));
            }
            Err(e) => {
                let errno = e.errno();
                operation.complete("mkdir", Some(errno), None);
                reply.error(errno)
            }
        }
    }

    fn setxattr(
        &self,
        req: &Request,
        ino: INodeNo,
        name: &std::ffi::OsStr,
        value: &[u8],
        flags: i32,
        position: u32,
        reply: fuser::ReplyEmpty,
    ) {
        use std::os::unix::ffi::OsStrExt;
        let operation = self.for_operation(req);
        operation.log_route("setxattr", ino.0);
        let result = if position != 0 {
            Err(crate::store::StoreError::Local(libc::EINVAL))
        } else {
            operation.xattr_path(ino).and_then(|path| {
                operation.store.set_xattr_in(
                    &operation.context,
                    &path,
                    name.as_bytes(),
                    value,
                    flags,
                )
            })
        };
        match result {
            Ok(()) => {
                operation.store.mutation_inode_in(&operation.context, ino.0);
                operation.complete("setxattr", None, None);
                reply.ok()
            }
            Err(e) => {
                let errno = crate::filesystem::ops::error::OpError::from(e).errno();
                operation.complete("setxattr", Some(errno), None);
                reply.error(errno)
            }
        }
    }
    fn getxattr(
        &self,
        req: &Request,
        ino: INodeNo,
        name: &std::ffi::OsStr,
        size: u32,
        reply: fuser::ReplyXattr,
    ) {
        use std::os::unix::ffi::OsStrExt;
        let operation = self.for_operation(req);
        operation.log_route("getxattr", ino.0);
        let result = operation.xattr_path(ino).and_then(|path| {
            operation
                .store
                .get_xattr_in(&operation.context, &path, name.as_bytes())
        });
        reply_xattr(&operation, "getxattr", result, size, reply);
    }
    fn listxattr(&self, req: &Request, ino: INodeNo, size: u32, reply: fuser::ReplyXattr) {
        let operation = self.for_operation(req);
        operation.log_route("listxattr", ino.0);
        let result = operation
            .xattr_path(ino)
            .and_then(|path| operation.store.list_xattr_in(&operation.context, &path));
        reply_xattr(&operation, "listxattr", result, size, reply);
    }
    fn removexattr(
        &self,
        req: &Request,
        ino: INodeNo,
        name: &std::ffi::OsStr,
        reply: fuser::ReplyEmpty,
    ) {
        use std::os::unix::ffi::OsStrExt;
        let operation = self.for_operation(req);
        operation.log_route("removexattr", ino.0);
        let result = operation.xattr_path(ino).and_then(|path| {
            operation
                .store
                .remove_xattr_in(&operation.context, &path, name.as_bytes())
        });
        match result {
            Ok(()) => {
                operation.store.mutation_inode_in(&operation.context, ino.0);
                operation.complete("removexattr", None, None);
                reply.ok()
            }
            Err(e) => {
                let errno = crate::filesystem::ops::error::OpError::from(e).errno();
                operation.complete("removexattr", Some(errno), None);
                reply.error(errno)
            }
        }
    }

    // misc.rs
    /// Read the target of a symlink (`readlink`). Delegates to
    /// `misc::readlink`.
    fn readlink(&self, req: &Request, ino: INodeNo, reply: fuser::ReplyData) {
        let operation = self.for_operation(req);
        operation.log_route("readlink", ino.0);
        misc::readlink(&operation, req, ino, reply);
    }

    /// Create a special file (device/fifo/socket) — `mknod`. Delegates
    /// to `misc::mknod`.
    fn mknod(
        &self,
        req: &Request,
        parent: INodeNo,
        name: &std::ffi::OsStr,
        mode: u32,
        umask: u32,
        rdev: u32,
        reply: fuser::ReplyEntry,
    ) {
        let operation = self.for_operation(req);
        misc::mknod(&operation, req, parent, name, mode, umask, rdev, reply);
    }

    /// Create a symlink at `parent/link_name` pointing to `target`.
    /// Delegates to `misc::symlink`.
    fn symlink(
        &self,
        req: &Request,
        parent: INodeNo,
        link_name: &std::ffi::OsStr,
        target: &Path,
        reply: fuser::ReplyEntry,
    ) {
        let operation = self.for_operation(req);
        misc::symlink(&operation, req, parent, link_name, target, reply);
    }

    /// Create a hard link `newparent/newname` referring to `ino`.
    /// Delegates to `misc::link`.
    fn link(
        &self,
        req: &Request,
        ino: INodeNo,
        newparent: INodeNo,
        newname: &std::ffi::OsStr,
        reply: fuser::ReplyEntry,
    ) {
        let operation = self.for_operation(req);
        misc::link(&operation, req, ino, newparent, newname, reply);
    }
}

fn reply_xattr(
    fs: &Fs,
    op: &'static str,
    result: Result<Vec<u8>, crate::store::StoreError>,
    size: u32,
    reply: fuser::ReplyXattr,
) {
    match result {
        Ok(data) if size == 0 => {
            fs.complete(op, None, Some(data.len()));
            reply.size(data.len() as u32)
        }
        Ok(data) if data.len() <= size as usize => {
            fs.complete(op, None, Some(data.len()));
            reply.data(&data)
        }
        Ok(_) => {
            fs.complete(op, Some(fuser::Errno::ERANGE), None);
            reply.error(fuser::Errno::ERANGE)
        }
        Err(e) => {
            let errno = crate::filesystem::ops::error::OpError::from(e).errno();
            fs.complete(op, Some(errno), None);
            reply.error(errno)
        }
    }
}

pub(super) mod helpers_for_create {
    use super::{CreateEntry, Fs, Request};
    use crate::filesystem::ops::{
        error::{OpError, OpResult},
        helpers,
    };
    use std::ffi::OsStr;

    pub(in crate::filesystem) fn entry(
        fs: &Fs,
        req: &Request,
        parent: u64,
        name: &OsStr,
        kind: CreateEntry,
    ) -> OpResult<fuser::FileAttr> {
        create(fs.store.as_ref(), &fs.context, parent, name, kind).and_then(|inode| {
            helpers::attr_or_not_found(fs.store.as_ref(), &fs.context, inode, req.uid(), req.gid())
        })
    }

    pub(in crate::filesystem) fn create(
        store: &dyn crate::StoreApi,
        ctx: &crate::telemetry::OperationContext,
        parent: u64,
        name: &OsStr,
        kind: CreateEntry,
    ) -> OpResult<u64> {
        Ok(store.create_in(ctx, &path(store, ctx, parent, name)?, kind)?)
    }

    pub(super) fn path(
        store: &dyn crate::StoreApi,
        ctx: &crate::telemetry::OperationContext,
        parent: u64,
        name: &OsStr,
    ) -> OpResult<String> {
        if name == "." || name == ".." || name.as_encoded_bytes().contains(&b'/') || name.is_empty()
        {
            return Err(OpError::InvalidInput);
        }
        let path = helpers::child_path(&helpers::path_of(store, ctx, parent)?, name)?;
        ctx.observe_path(&path);
        Ok(path)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::types::FsEntryKind;
    use crate::store::mock::MockStore;

    /// The DI seam works end-to-end: an `Fs` over a fake store serves
    /// attrs without a runtime, a server, or a FUSE session.
    #[test]
    fn attr_for_reads_through_the_injected_store() {
        let store = MockStore::new();
        store.insert("/", 1, FsEntryKind::Directory);
        let fs = Fs::with_store(Box::new(store));

        let attr = fs.attr_for(1, 1000, 1000).expect("root is known");
        assert_eq!(attr.ino, INodeNo(1));
        assert_eq!(attr.kind, fuser::FileType::Directory);
        assert_eq!(attr.nlink, 2);
        assert!(fs.attr_for(2, 1000, 1000).is_none());
    }
}
