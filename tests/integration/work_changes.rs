use crate::common::{TestServer, require_fuse};
use punkfs::{
    FsNode, MountOptions, PunkFs, SetattrChanges, Store, StoreApi, telemetry::OperationContext,
};
use std::{os::unix::fs::FileExt, sync::Arc, time::Duration};
use tokio::sync::broadcast::Receiver;

fn expect_hints(
    rt: &tokio::runtime::Runtime,
    changes: &mut Receiver<punkfs::store::RemoteChange>,
    owner: &str,
    guid: &str,
    ctx: Option<&OperationContext>,
    handles: &[&str],
) {
    let mut got = Vec::new();
    for _ in handles {
        let event = rt.block_on(async {
            tokio::time::timeout(Duration::from_secs(3), changes.recv())
                .await
                .expect("open did not receive a change hint")
                .unwrap()
        });
        assert_eq!(event.owner_node, owner);
        assert_eq!(event.change.guid, guid);
        if let Some(ctx) = ctx {
            assert_eq!(event.change.correlation_id, ctx.id().to_string());
        }
        assert!(event.change.data_changed);
        got.push(event.change.recipient_handle);
    }
    got.sort();
    let mut expected = handles.to_vec();
    expected.sort();
    assert_eq!(got, expected);
    assert!(
        rt.block_on(async {
            tokio::time::timeout(Duration::from_millis(150), changes.recv())
                .await
                .is_err()
        }),
        "unexpected extra hint"
    );
}

#[test]
fn store_exposes_one_hint_per_open_but_atomic_path_ops_do_not_subscribe() {
    let server = TestServer::empty();
    server.seed("held", b"x");
    server.seed("other", b"x");
    let client = |id: &str| {
        Store::new_nodes(
            &[("test-node".into(), server.url.clone())],
            FsNode { node_id: id.into() },
        )
        .unwrap()
    };
    let store = client("client");
    let atomic = client("atomic");
    let ctx = OperationContext::new();
    store.ensure_listed_in(&ctx, "/").unwrap();
    atomic.ensure_listed_in(&ctx, "/").unwrap();
    let inode = store.get_inode("/held").unwrap();
    let guid = store.get_entry(inode).unwrap().guid;
    let mut changes = store.subscribe_changes();
    let mut atomic_changes = atomic.subscribe_changes();
    let first = store.open_file_in(&ctx, inode, libc::O_RDONLY).unwrap();
    let second = store.open_file_in(&ctx, inode, libc::O_RDONLY).unwrap();
    assert_ne!(first.notification_handle(), second.notification_handle());
    let rt = tokio::runtime::Runtime::new().unwrap();
    atomic.write_in(&ctx, "/other", 0, b"Q").unwrap();
    // This mutation originates on the same opener as both descriptions, but
    // is handle-less: there is no writer handle to exclude.
    store.write_in(&ctx, "/held", 0, b"Y").unwrap();
    expect_hints(
        &rt,
        &mut changes,
        "test-node",
        &guid,
        Some(&ctx),
        &[first.notification_handle(), second.notification_handle()],
    );
    atomic.read_in(&ctx, "/held", 0, 1).unwrap();
    atomic.fsync_in(&ctx, "/held", false).unwrap();
    atomic.refresh_in(&ctx, "/held").unwrap();
    atomic
        .setattr_in(
            &ctx,
            "/held",
            SetattrChanges {
                size: Some(0),
                ..Default::default()
            },
        )
        .unwrap();
    expect_hints(
        &rt,
        &mut changes,
        "test-node",
        &guid,
        Some(&ctx),
        &[first.notification_handle(), second.notification_handle()],
    );
    drop(first);
    atomic.write_in(&ctx, "/held", 0, b"Z").unwrap();
    expect_hints(
        &rt,
        &mut changes,
        "test-node",
        &guid,
        Some(&ctx),
        &[second.notification_handle()],
    );
    expect_hints(&rt, &mut atomic_changes, "test-node", &guid, None, &[]);
    store.work_hub().shutdown();
    atomic.write_in(&ctx, "/held", 0, b"W").unwrap();
    expect_hints(&rt, &mut changes, "test-node", &guid, None, &[]);
}

#[test]
fn owner_local_store_hints_exclude_the_fuse_writer_and_survive_rename() {
    if !require_fuse() {
        return;
    }
    let backing = tempfile::tempdir().unwrap();
    std::fs::write(backing.path().join("file"), b"hello").unwrap();
    let store = Arc::new(
        Store::new_local(
            &[],
            FsNode {
                node_id: "owner".into(),
            },
            backing.path(),
        )
        .unwrap(),
    );
    let ctx = OperationContext::new();
    store.ensure_listed_in(&ctx, "/").unwrap();
    let inode = store.get_inode("/file").unwrap();
    let guid = store.get_entry(inode).unwrap().guid;
    let reader = store.open_file_in(&ctx, inode, libc::O_RDONLY).unwrap();
    let mut changes = store.subscribe_changes();
    let mount = tempfile::tempdir().unwrap();
    let _session = PunkFs::mount(mount.path(), MountOptions::new(store.clone())).unwrap();
    let writer = std::fs::OpenOptions::new()
        .write(true)
        .open(mount.path().join("file"))
        .unwrap();
    let rt = tokio::runtime::Runtime::new().unwrap();
    writer.write_at(b"A", 0).unwrap();
    expect_hints(
        &rt,
        &mut changes,
        "owner",
        &guid,
        None,
        &[reader.notification_handle()],
    );
    std::fs::rename(mount.path().join("file"), mount.path().join("renamed")).unwrap();
    for _ in 0..2 {
        let got = changes.try_recv().unwrap();
        assert_eq!(got.change.guid, guid);
        assert!(got.change.metadata_changed);
        assert!(!got.change.data_changed);
    }
    writer.write_at(b"B", 0).unwrap();
    expect_hints(
        &rt,
        &mut changes,
        "owner",
        &guid,
        None,
        &[reader.notification_handle()],
    );
    drop(reader);
    writer.write_at(b"C", 0).unwrap();
    expect_hints(&rt, &mut changes, "owner", &guid, None, &[]);
}
