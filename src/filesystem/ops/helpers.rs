//! Helpers shared by the op modules: path joining and the one function
//! that turns a catalog entry into the `FileAttr` the kernel sees.
use std::ffi::OsStr;
use std::path::Path;

use fuser::FileAttr;
use fuser::FileType;
use fuser::INodeNo;

use super::error::{OpError, OpResult};
use crate::core::types::{FileAttrData, FsEntryKind};
use crate::store::StoreApi;

/// Convert catalog kind to the `FileType` the kernel is told.
///
/// `Unknown` presents as a regular file: an entry we have not listed yet
/// still has to answer `stat`, and claiming "unknown" is not an option in
/// the FUSE protocol.
pub(crate) fn file_type(kind: FsEntryKind) -> FileType {
    match kind {
        FsEntryKind::Directory => FileType::Directory,
        FsEntryKind::Link => FileType::Symlink,
        FsEntryKind::Fifo => FileType::NamedPipe,
        FsEntryKind::Socket => FileType::Socket,
        FsEntryKind::BlockDevice => FileType::BlockDevice,
        FsEntryKind::CharDevice => FileType::CharDevice,
        FsEntryKind::Unknown | FsEntryKind::File => FileType::RegularFile,
    }
}

/// Build the attr we serve for an entry.
///
/// Zero permission bits, user/group IDs, and epoch timestamps are real
/// values, not sentinels. The backing attributes are therefore preserved.
pub(crate) fn attr_from(inode: u64, attr: &FileAttrData, _uid: u32, _gid: u32) -> FileAttr {
    let kind = file_type(attr.kind);
    let nlink = match attr.stat.nlink {
        0 if kind == FileType::Directory => 2,
        0 => 1,
        n => n,
    };

    FileAttr {
        ino: INodeNo(inode),
        size: attr.stat.size,
        blocks: attr.stat.blocks as u64,
        atime: attr.times.accessed,
        mtime: attr.times.modified,
        ctime: attr.times.changed,
        crtime: attr.times.created,
        kind,
        perm: attr.access.mode,
        nlink,
        uid: attr.access.uid,
        gid: attr.access.gid,
        rdev: attr.stat.rdev,
        blksize: if attr.stat.block_size == 0 {
            512
        } else {
            attr.stat.block_size as u32
        },
        flags: attr.stat.flags,
    }
}

/// Descriptor metadata is live: zero links means the opened inode has been
/// unlinked, rather than that catalog metadata is missing.
pub(crate) fn descriptor_attr(inode: u64, attr: &FileAttrData, uid: u32, gid: u32) -> FileAttr {
    let mut reply = attr_from(inode, attr, uid, gid);
    reply.nlink = attr.stat.nlink;
    reply
}

/// Attributes for `inode`, or `None` if the store has no such entry.
#[cfg(test)]
pub(crate) fn attr_for(store: &dyn StoreApi, inode: u64, uid: u32, gid: u32) -> Option<FileAttr> {
    let entry = store.get_entry(inode)?;
    Some(attr_from(inode, &entry.attr, uid, gid))
}

/// Like [`attr_for`], but reports an unknown inode as `ENOENT`.
pub(crate) fn attr_or_not_found(
    store: &dyn StoreApi,
    ctx: &crate::telemetry::OperationContext,
    inode: u64,
    uid: u32,
    gid: u32,
) -> OpResult<FileAttr> {
    let entry = store
        .catalog_inode_in(ctx, inode)?
        .ok_or(OpError::NotFound)?;
    observe_entry(ctx, &entry);
    Ok(attr_from(inode, &entry.attr, uid, gid))
}

pub(crate) fn observe_entry(
    ctx: &crate::telemetry::OperationContext,
    entry: &crate::core::types::FsEntry,
) {
    if entry.kind == FsEntryKind::Directory {
        ctx.observe_path(&entry.path);
    } else {
        ctx.observe_object(&entry.path, &entry.guid, &entry.node_id);
    }
}

/// Resolve the subject inode, rather than an intermediate parent directory.
pub(crate) fn target_path(
    store: &dyn StoreApi,
    ctx: &crate::telemetry::OperationContext,
    inode: u64,
) -> OpResult<String> {
    let entry = store
        .catalog_inode_in(ctx, inode)?
        .ok_or(OpError::NotFound)?;
    observe_entry(ctx, &entry);
    Ok(entry.path)
}

/// Resolve an inode to its catalog path.
pub(crate) fn path_of(
    store: &dyn StoreApi,
    ctx: &crate::telemetry::OperationContext,
    inode: u64,
) -> OpResult<String> {
    store
        .catalog_inode_in(ctx, inode)?
        .map(|e| e.path)
        .ok_or(OpError::NotFound)
}

/// Join a directory path with a single child name.
///
/// Handles the two names the kernel may pass without them existing in the
/// catalog: `.` resolves to the directory itself and `..` to its parent
/// (`/` is its own parent). Any other name is appended to `parent`.
///
/// Errors with `EINVAL` for a non-UTF8 name — punkfs paths are `String`
/// for now.
pub(crate) fn child_path(parent: &str, name: &OsStr) -> OpResult<String> {
    if name == "." {
        return Ok(parent.to_owned());
    }
    if name == ".." {
        return Ok(parent
            .rsplit_once('/')
            .map(|(head, _)| if head.is_empty() { "/" } else { head })
            .unwrap_or("/")
            .to_owned());
    }

    let joined = Path::new(parent).join(name);
    joined
        .to_str()
        .map(str::to_owned)
        .ok_or(OpError::InvalidInput)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::types::{Access, FileTimes, Stat};
    use std::time::{Duration, UNIX_EPOCH};

    fn attr_data(kind: FsEntryKind) -> FileAttrData {
        FileAttrData {
            guid: "u".into(),
            kind,
            ..FileAttrData::default()
        }
    }

    /// Path joining must resolve `.`/`..` arithmetically and reject
    /// non-UTF8 names, so the same helper is safe to feed kernel names.
    #[test]
    fn child_path_joins_resolves_dots_and_rejects_non_utf8() {
        assert_eq!(child_path("/a", OsStr::new("b")).unwrap(), "/a/b");
        assert_eq!(child_path("/", OsStr::new("b")).unwrap(), "/b");
        assert_eq!(child_path("/a/b", OsStr::new(".")).unwrap(), "/a/b");
        assert_eq!(child_path("/a/b", OsStr::new("..")).unwrap(), "/a");
        assert_eq!(child_path("/a", OsStr::new("..")).unwrap(), "/");
        assert_eq!(child_path("/", OsStr::new("..")).unwrap(), "/");
        #[cfg(unix)]
        {
            use std::os::unix::ffi::OsStrExt;
            let bad = OsStr::from_bytes(&[0xff, 0xfe]);
            assert_eq!(child_path("/a", bad).unwrap_err(), OpError::InvalidInput);
        }
    }

    /// Catalog entries translate into kernel attrs: stored metadata wins,
    /// unknown fields get usable defaults, and every entry kind maps to a
    /// real `FileType`.
    #[test]
    fn attr_from_translates_kinds_and_defaults_or_stored_values() {
        let defaults = attr_from(7, &attr_data(FsEntryKind::File), 1000, 1001);
        assert_eq!(defaults.ino, INodeNo(7));
        assert_eq!(defaults.kind, FileType::RegularFile);
        assert_eq!(defaults.nlink, 1);
        assert_eq!(defaults.blksize, 512);

        let mut data = attr_data(FsEntryKind::Directory);
        data.access = Access {
            mode: 0o750,
            uid: 33,
            gid: 44,
        };
        data.stat = Stat {
            size: 4096,
            nlink: 5,
            block_size: 4096,
            ..Stat::default()
        };
        data.times.accessed = UNIX_EPOCH + Duration::from_secs(100);

        let stored = attr_from(2, &data, 1000, 1001);
        assert_eq!(stored.kind, FileType::Directory);
        assert_eq!(stored.perm, 0o750);
        assert_eq!((stored.uid, stored.gid), (33, 44));
        assert_eq!(stored.nlink, 5);
        assert_eq!(stored.size, 4096);
        assert_eq!(stored.blksize, 4096);
        assert_eq!(stored.atime, UNIX_EPOCH + Duration::from_secs(100));

        assert_eq!(file_type(FsEntryKind::Link), FileType::Symlink);
        assert_eq!(file_type(FsEntryKind::Unknown), FileType::RegularFile);
        assert_eq!(file_type(FsEntryKind::File), FileType::RegularFile);
    }

    /// A directory without an explicit link count defaults to two links.
    #[test]
    fn defaults_for_dirs_and_stored_times() {
        assert_eq!(
            attr_from(1, &attr_data(FsEntryKind::Directory), 0, 0).nlink,
            2
        );
        let mut data = attr_data(FsEntryKind::File);
        data.times = FileTimes::from_secs(1, 2, 3, 4);
        let carried = attr_from(1, &data, 0, 0);
        assert_eq!(carried.atime, UNIX_EPOCH + Duration::from_secs(1));
        assert_eq!(carried.mtime, UNIX_EPOCH + Duration::from_secs(2));
        assert_eq!(carried.ctime, UNIX_EPOCH + Duration::from_secs(3));
        assert_eq!(carried.crtime, UNIX_EPOCH + Duration::from_secs(4));
    }
}
