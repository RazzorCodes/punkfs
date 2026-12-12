//! Real peer processes: fanout updates the persistent catalog without a
//! foreground lookup on the receiving mount.
use super::{Node, addresses, require_fuse};
use serde_json::Value;
use std::{
    fs,
    os::unix::fs::PermissionsExt,
    time::{Duration, Instant},
};

fn events(node: &Node, operation: &str, message: &str) -> usize {
    fs::read_to_string(node._logs.path().join("node.jsonl"))
        .unwrap_or_default()
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|v| {
            v["component"] == "peer.control"
                && v["operation"] == operation
                && v["message"] == message
        })
        .count()
}
fn wait(mut check: impl FnMut() -> bool, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    while !check() {
        assert!(
            Instant::now() < deadline,
            "condition not met after {timeout:?}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn creation_and_batched_metadata_refresh_the_peer_database_without_a_lookup() {
    if !require_fuse() {
        return;
    }
    let addresses = addresses(2);
    let owner = Node::start(
        "owner",
        tempfile::tempdir().unwrap(),
        addresses[0],
        &[("reader".into(), addresses[1])],
    );
    let mut reader = Node::start(
        "reader",
        tempfile::tempdir().unwrap(),
        addresses[1],
        &[("owner".into(), addresses[0])],
    );
    wait(
        || events(&owner, "enroll", "peer enrolled") > 0,
        Duration::from_secs(8),
    );
    let before = events(&reader, "punkfs.update", "catalog hint reconciled");
    fs::write(owner.path().join("first"), b"one").unwrap();
    wait(
        || events(&reader, "punkfs.update", "catalog hint reconciled") > before,
        Duration::from_secs(8),
    );
    let middle = events(&reader, "punkfs.update", "catalog hint reconciled");
    fs::write(owner.path().join("second"), b"two").unwrap();
    wait(
        || events(&reader, "punkfs.update", "catalog hint reconciled") > middle,
        Duration::from_secs(8),
    );
    assert_eq!(
        events(&owner, "punkfs.update", "hint admitted"),
        2,
        "each creation is offered separately"
    );
    // Wait for earlier create/write activity to flush, then use one warmup
    // mutation to synchronize just after a modification timer tick.
    std::thread::sleep(Duration::from_millis(1600));
    let warm = events(&reader, "punkfs.modified", "modification hint received");
    fs::set_permissions(
        owner.path().join("first"),
        fs::Permissions::from_mode(0o600),
    )
    .unwrap();
    wait(
        || events(&reader, "punkfs.modified", "modification hint received") > warm,
        Duration::from_secs(4),
    );
    let sent = events(&owner, "punkfs.modified", "hint admitted");
    let received = events(&reader, "punkfs.modified", "modification hint received");
    let reconciled = events(&reader, "punkfs.update", "catalog hint reconciled");
    for mode in [0o640, 0o660] {
        fs::set_permissions(owner.path().join("first"), fs::Permissions::from_mode(mode)).unwrap();
    }
    for mode in [0o600, 0o640] {
        fs::set_permissions(
            owner.path().join("second"),
            fs::Permissions::from_mode(mode),
        )
        .unwrap();
    }
    wait(
        || events(&reader, "punkfs.modified", "modification hint received") >= received + 2,
        Duration::from_secs(5),
    );
    wait(
        || events(&reader, "punkfs.update", "catalog hint reconciled") > reconciled,
        Duration::from_secs(5),
    );
    std::thread::sleep(Duration::from_millis(1400));
    assert_eq!(
        events(&owner, "punkfs.modified", "hint admitted") - sent,
        1,
        "all changes in the interval share one message"
    );
    assert_eq!(
        events(&reader, "punkfs.modified", "modification hint received") - received,
        2,
        "one entry per modified GUID"
    );
    // No access to reader.path() after startup: the update must come from the
    // received peer messages, not a foreground listing.
    reader.stop();
    let db = punkfs::db::persistent::PersistentDb::open(&reader._logs.path().join("catalog.redb"))
        .unwrap();
    let first = db
        .get_by_path("/first")
        .unwrap()
        .expect("first creation persisted");
    let second = db
        .get_by_path("/second")
        .unwrap()
        .expect("second creation persisted");
    assert_eq!(first.node_id, "owner");
    assert_eq!(second.node_id, "owner");
    assert_eq!(first.attr.access.mode & 0o777, 0o660);
    assert_eq!(second.attr.access.mode & 0o777, 0o640);
}

#[test]
fn application_heartbeat_is_offered_and_ignored_by_the_receiver() {
    if !require_fuse() {
        return;
    }
    let addrs = addresses(2);
    let reader = Node::start("reader", tempfile::tempdir().unwrap(), addrs[0], &[]);
    let owner = Node::start(
        "owner",
        tempfile::tempdir().unwrap(),
        addrs[1],
        &[("reader".into(), addrs[0])],
    );
    wait(
        || events(&owner, "enroll", "peer enrolled") > 0,
        Duration::from_secs(8),
    );
    let start = Instant::now();
    wait(
        || events(&owner, "punkfs.heartbeat", "hint admitted") > 0,
        Duration::from_secs(75),
    );
    assert!(start.elapsed() <= Duration::from_secs(75));
    assert_eq!(events(&reader, "punkfs.heartbeat", "heartbeat received"), 0);
    assert_eq!(
        events(&owner, "punkfs.modified", "hint admitted"),
        0,
        "empty modification ticks send nothing"
    );
    assert_eq!(
        events(&reader, "punkfs.update", "catalog hint reconciled"),
        0
    );
}

#[test]
fn modifications_during_disconnect_are_not_replayed_on_reenrollment() {
    if !require_fuse() {
        return;
    }
    let addrs = addresses(2);
    let root = tempfile::tempdir().unwrap();
    fs::write(root.path().join("existing"), b"old").unwrap();
    let owner = Node::start("owner", root, addrs[0], &[("reader".into(), addrs[1])]);
    let mut reader = Node::start(
        "reader",
        tempfile::tempdir().unwrap(),
        addrs[1],
        &[("owner".into(), addrs[0])],
    );
    wait(
        || events(&owner, "enroll", "peer enrolled") > 0,
        Duration::from_secs(8),
    );
    reader.stop();
    wait(
        || events(&owner, "leave", "peer unreachable") > 0,
        Duration::from_secs(8),
    );
    fs::set_permissions(
        owner.path().join("existing"),
        fs::Permissions::from_mode(0o640),
    )
    .unwrap();
    // Wait longer than the maximum batching interval while no route exists.
    std::thread::sleep(Duration::from_millis(1600));
    let reader = Node::start(
        "reader",
        tempfile::tempdir().unwrap(),
        addrs[1],
        &[("owner".into(), addrs[0])],
    );
    wait(
        || events(&reader, "enroll", "peer enrolled") > 0,
        Duration::from_secs(8),
    );
    std::thread::sleep(Duration::from_millis(1600));
    assert_eq!(
        events(&reader, "punkfs.modified", "modification hint received"),
        0,
        "offline hint must not be replayed"
    );
}
