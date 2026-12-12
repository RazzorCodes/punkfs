//! Path resolution and metadata queries: lookup, getattr.
//!
//! These are the two ops every other filesystem activity starts with:
//! the kernel asks `lookup` to turn a (parent dir, name) pair into an
//! inode, and `getattr` to describe any inode.
//!
//! Each op is split in two:
//! - `*_decision` does the work against `&dyn StoreApi` and plain values,
//!   so it is unit testable (see the `tests` module at the bottom).
//! - the same-named FUSE function unwraps `Request`/`Reply` and maps the
//!   decision result onto the reply.
use std::ffi::OsStr;

use fuser::FileAttr;
use fuser::FileHandle;
use fuser::Generation;
use fuser::INodeNo;
use fuser::ReplyAttr;
use fuser::ReplyEntry;
use fuser::Request;

use super::error::{OpError, OpResult};
use super::helpers;
use crate::TIMEOUT;
use crate::filesystem::filesystem::Fs;
use crate::store::StoreApi;

/// A failed refresh can still serve last-known metadata, but that fallback
/// must remain distinguishable from a successful owner response in telemetry.
fn refresh_or_cached(
    store: &dyn StoreApi,
    ctx: &crate::telemetry::OperationContext,
    entry: &crate::core::types::FsEntry,
) -> crate::core::types::FileAttrData {
    match store.refresh_in(ctx, &entry.path) {
        Ok(attr) => attr,
        Err(error) => {
            if let Some(logger) = crate::telemetry::global()
                .filter(|logger| logger.enabled(crate::telemetry::Severity::Warning))
            {
                let mut event = crate::telemetry::Event::new(
                    crate::telemetry::Severity::Warning,
                    "filesystem.metadata",
                    "attribute refresh failed; using cached metadata",
                );
                event.operation = Some("fallback".into());
                event
                    .fields
                    .insert("error".into(), serde_json::json!(format!("{error:?}")));
                logger.emit_in(ctx, event);
            }
            entry.attr.clone()
        }
    }
}

/// Resolve `parent`/`name` to an inode and its attributes.
///
/// Params:
/// - `store`: the catalog to resolve against.
/// - `uid`/`gid`: the caller's ids (fallback owners in `attr_for`).
/// - `parent`: inode of the containing directory.
/// - `name`: child entry name; `.` and `..` are handled without a lookup.
///
/// Behaviour:
/// - An unknown `parent` is `ENOENT`.
/// - For a normal name the parent's listing is validated, reusing a fresh
///   complete cache entry when available. A failed fetch falls back to the
///   last known listing.
/// - A name not present in the listing is `ENOENT`.
/// - A non-UTF8 name is `EINVAL`.
pub(crate) fn lookup_decision(
    store: &dyn StoreApi,
    ctx: &crate::telemetry::OperationContext,
    uid: u32,
    gid: u32,
    parent: u64,
    name: &OsStr,
) -> OpResult<(u64, FileAttr)> {
    let parent_path = helpers::path_of(store, ctx, parent)?;
    let full_path = helpers::child_path(&parent_path, name)?;
    ctx.observe_path(&full_path);

    // `.`/`..` are resolved arithmetically; only real children need a
    // server round trip.
    if name != "." && name != ".." {
        let _ = store.ensure_listed_in(ctx, &parent_path);
    }

    if store.has_conflict(&full_path) {
        return Err(OpError::Local(libc::EIO));
    }
    let entry = store
        .catalog_path_in(ctx, &full_path)?
        .ok_or(OpError::NotFound)?;
    helpers::observe_entry(ctx, &entry);
    // A publication can populate the name before its first write reaches
    // the owner. Return the owner's current size for a remote regular file:
    // the kernel uses size for its local file position, even though the
    // owner decides where O_APPEND bytes are placed.
    let attr = if store.has_local_backing()
        && entry.kind == crate::core::types::FsEntryKind::File
        && entry.node_id != store.node_id()
    {
        match store.fresh_attr_in(ctx, &entry.path)? {
            Some(attr) => attr,
            None => refresh_or_cached(store, ctx, &entry),
        }
    } else {
        entry.attr
    };
    Ok((
        entry.inode,
        helpers::attr_from(entry.inode, &attr, uid, gid),
    ))
}

/// Attributes of an inode.
///
/// A fresh cached attribute is reused; otherwise the owner is asked. If
/// that fails, the last known entry keeps offline browsing usable.
pub(crate) fn getattr_decision(
    store: &dyn StoreApi,
    ctx: &crate::telemetry::OperationContext,
    uid: u32,
    gid: u32,
    ino: u64,
) -> OpResult<FileAttr> {
    let entry = store.catalog_inode_in(ctx, ino)?.ok_or(OpError::NotFound)?;
    helpers::observe_entry(ctx, &entry);
    if store.has_conflict(&entry.path) {
        return Err(OpError::Local(libc::EIO));
    }
    let attr = match store.fresh_attr_in(ctx, &entry.path)? {
        Some(attr) => attr,
        None => refresh_or_cached(store, ctx, &entry),
    };
    Ok(helpers::attr_from(ino, &attr, uid, gid))
}

pub(crate) fn lookup(fs: &Fs, req: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEntry) {
    match lookup_decision(
        fs.store.as_ref(),
        &fs.context,
        req.uid(),
        req.gid(),
        parent.0,
        name,
    )
    .and_then(|(inode, attr)| Ok((inode, fs.mount_attr(attr)?)))
    {
        // Zero TTL so the kernel re-asks us instead of caching.
        Ok((inode, attr)) => {
            fs.log_route("lookup", inode);
            fs.complete("lookup", None, None);
            reply.entry(&TIMEOUT, &attr, Generation(0));
        }
        Err(e) => {
            let errno = e.errno();
            fs.complete("lookup", Some(errno), None);
            reply.error(errno)
        }
    }
}

pub(crate) fn getattr(
    fs: &Fs,
    req: &Request,
    ino: INodeNo,
    fh: Option<FileHandle>,
    reply: ReplyAttr,
) {
    let result = match fh.filter(|fh| fh.0 != 0) {
        Some(fh) => fs.description(ino, fh).and_then(|file| {
            Ok(helpers::descriptor_attr(
                ino.0,
                &file.attr(&fs.context)?,
                req.uid(),
                req.gid(),
            ))
        }),
        None => getattr_decision(fs.store.as_ref(), &fs.context, req.uid(), req.gid(), ino.0),
    };
    match result.and_then(|attr| fs.mount_attr(attr)) {
        Ok(attr) => {
            fs.log_route("getattr", ino.0);
            fs.complete("getattr", None, None);
            reply.attr(&TIMEOUT, &attr);
        }
        Err(e) => {
            let errno = e.errno();
            fs.complete("getattr", Some(errno), None);
            reply.error(errno)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::types::FsEntryKind;
    use crate::store::mock::MockStore;

    fn seeded() -> MockStore {
        let store = MockStore::new();
        store.insert("/", 1, FsEntryKind::Directory);
        store.insert("/docs", 2, FsEntryKind::Directory);
        store.insert("/docs/readme", 3, FsEntryKind::File);
        store
    }

    /// Name resolution walks parent path -> listing -> inode and back to
    /// attrs, and `.`/`..` resolve arithmetically without a server round
    /// trip.
    #[test]
    fn lookup_resolves_and_dot_names_skip_the_network() {
        let store = seeded();
        let (ino, _) = lookup_decision(
            &store,
            &crate::telemetry::OperationContext::new(),
            7,
            8,
            2,
            OsStr::new("readme"),
        )
        .unwrap();
        assert_eq!(ino, 3);
        assert_eq!(store.listed(), vec!["/docs".to_string()]);

        assert_eq!(
            lookup_decision(
                &store,
                &crate::telemetry::OperationContext::new(),
                7,
                8,
                2,
                OsStr::new(".")
            )
            .unwrap()
            .0,
            2
        );
        assert_eq!(
            lookup_decision(
                &store,
                &crate::telemetry::OperationContext::new(),
                7,
                8,
                2,
                OsStr::new("..")
            )
            .unwrap()
            .0,
            1
        );
        assert!(
            store.listed().iter().filter(|d| **d == "/docs").count() == 1,
            "dot names must not trigger another listing"
        );
    }

    /// Browse must survive a momentary outage: a failed listing is swallowed
    /// and the cached answer is served.
    #[test]
    fn lookup_offline_failure_is_swallowed() {
        let store = seeded();
        store.fail_ensure_listed(crate::store::StoreError::Io("down".into()));
        let (ino, _) = lookup_decision(
            &store,
            &crate::telemetry::OperationContext::new(),
            7,
            8,
            2,
            OsStr::new("readme"),
        )
        .unwrap();
        assert_eq!(ino, 3);
    }

    /// Unknown names and parents report ENOENT; a refresh that fails still
    /// serves the cached metadata.
    #[test]
    fn missing_or_unreadable_entries_report_not_found() {
        let store = seeded();
        assert_eq!(
            lookup_decision(
                &store,
                &crate::telemetry::OperationContext::new(),
                7,
                8,
                2,
                OsStr::new("nope")
            )
            .unwrap_err(),
            OpError::NotFound
        );
        assert_eq!(
            lookup_decision(
                &store,
                &crate::telemetry::OperationContext::new(),
                7,
                8,
                99,
                OsStr::new("readme")
            )
            .unwrap_err(),
            OpError::NotFound
        );
        assert_eq!(
            getattr_decision(&store, &crate::telemetry::OperationContext::new(), 7, 8, 42)
                .unwrap_err(),
            OpError::NotFound
        );
    }

    /// getattr keeps answering from the cache when refresh fails, but serves
    /// freshly refreshed metadata (size/mode/owner) when it succeeds.
    #[test]
    fn getattr_refreshes_or_falls_back_to_the_cache() {
        use crate::core::types::{Access, FileAttrData, Stat};

        let offline = seeded();
        offline.fail_refresh();
        assert_eq!(
            getattr_decision(
                &offline,
                &crate::telemetry::OperationContext::new(),
                7,
                8,
                3
            )
            .unwrap()
            .ino,
            INodeNo(3)
        );

        let store = MockStore::new();
        store.insert("/", 1, FsEntryKind::Directory);
        store.insert_with(
            "/f",
            5,
            FsEntryKind::File,
            FileAttrData {
                guid: "guid-f".into(),
                kind: FsEntryKind::File,
                access: Access {
                    mode: 0o640,
                    uid: 33,
                    gid: 44,
                },
                stat: Stat {
                    size: 1234,
                    ..Stat::default()
                },
                ..FileAttrData::default()
            },
        );
        let attr =
            getattr_decision(&store, &crate::telemetry::OperationContext::new(), 7, 8, 5).unwrap();
        assert_eq!(attr.size, 1234);
        assert_eq!(attr.perm, 0o640);
        assert_eq!((attr.uid, attr.gid), (33, 44));
    }
}
