use super::{Node, addresses, require_fuse};
use serde_json::Value;
use std::{
    fs,
    os::unix::fs::{FileExt, PermissionsExt},
    time::{Duration, Instant},
};

#[test]
fn work_stream_notifies_same_peer_cross_peer_and_local_opens_except_writer() {
    if !require_fuse() {
        return;
    }
    let addr = addresses(3);
    let root = tempfile::tempdir().unwrap();
    fs::write(root.path().join("file"), b"hello").unwrap();
    let owner = Node::start(
        "owner",
        root,
        addr[0],
        &[("a".into(), addr[1]), ("b".into(), addr[2])],
    );
    let a = Node::start(
        "a",
        tempfile::tempdir().unwrap(),
        addr[1],
        &[("owner".into(), addr[0])],
    );
    let b = Node::start(
        "b",
        tempfile::tempdir().unwrap(),
        addr[2],
        &[("owner".into(), addr[0])],
    );
    let open = |n: &Node| {
        let deadline = Instant::now() + Duration::from_secs(8);
        loop {
            if let Ok(f) = fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(n.path().join("file"))
            {
                break f;
            }
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(20));
        }
    };
    let first = open(&a);
    let second = open(&a);
    let writer = open(&b);
    let _same_peer_reader = open(&b);
    let _local_reader = open(&owner);
    drop(first);
    let events = |n: &Node| -> Vec<Value> {
        fs::read_to_string(n._logs.path().join("node.jsonl"))
            .unwrap()
            .lines()
            .filter_map(|l| serde_json::from_str::<Value>(l).ok())
            .filter(|v| v["component"] == "work.connector")
            .collect()
    };
    let await_releases = |count: usize| {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let log = fs::read_to_string(owner._logs.path().join("node.jsonl")).unwrap();
            let releases = log
                .lines()
                .filter_map(|l| serde_json::from_str::<Value>(l).ok())
                .filter(|e| {
                    e["component"] == "operation.completed"
                        && e["operation"] == "release_file"
                        && e["fields"]["stage"] == "rpc_server"
                })
                .count();
            if releases >= count {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "owner did not receive {count} releases"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    };
    await_releases(1);
    writer.write_at(b"A", 0).unwrap();
    writer.sync_all().unwrap();
    fs::set_permissions(owner.path().join("file"), fs::Permissions::from_mode(0o660)).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let a_hints = events(&a);
        let b_hints = events(&b);
        let owner_hints = events(&owner);
        let counts = |hints: &[Value], data: bool| {
            hints
                .iter()
                .filter(|e| e["message"] == "file changed" && e["fields"]["data_changed"] == data)
                .count()
        };
        // A handle-less chmod reaches both opens on b. The previous write
        // reaches only b's other open, plus the cross-peer and local readers.
        if counts(&b_hints, false) >= 2
            && counts(&owner_hints, false) >= 1
            && counts(&a_hints, true) >= 1
            && counts(&a_hints, false) >= 1
        {
            assert_eq!(
                counts(&b_hints, true),
                1,
                "only the other b open should receive the write hint"
            );
            assert_eq!(counts(&b_hints, false), 2);
            assert_eq!(
                counts(&owner_hints, true),
                1,
                "the local open should receive the write hint"
            );
            assert_eq!(counts(&owner_hints, false), 1);
            let write_hint =
                |e: &&Value| e["message"] == "file changed" && e["fields"]["data_changed"] == true;
            let origin = b_hints.iter().find(write_hint).unwrap();
            assert_eq!(origin["fields"]["writer_node"], "b");
            for hints in [&a_hints, &owner_hints] {
                let change = hints.iter().find(write_hint).unwrap();
                assert_eq!(change["fields"]["guid"], origin["fields"]["guid"]);
                assert_eq!(change["fields"]["writer_node"], "b");
                assert_eq!(change["correlation_id"], origin["correlation_id"]);
            }
            break;
        }
        assert!(
            Instant::now() < deadline,
            "a: {a_hints:?} b: {b_hints:?} owner: {owner_hints:?}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    drop(second);
    await_releases(2);
    // Last release removes only this opener's interest, not the other peer's.
    let a_before = events(&a)
        .iter()
        .filter(|e| e["message"] == "file changed")
        .count();
    let b_before = events(&b)
        .iter()
        .filter(|e| e["message"] == "file changed")
        .count();
    fs::set_permissions(owner.path().join("file"), fs::Permissions::from_mode(0o640)).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while events(&b)
        .iter()
        .filter(|e| e["message"] == "file changed")
        .count()
        == b_before
    {
        assert!(
            Instant::now() < deadline,
            "owner mutation did not reach remaining opener"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(
        events(&a)
            .iter()
            .filter(|e| e["message"] == "file changed")
            .count(),
        a_before
    );
}

#[test]
fn disconnected_peer_releases_owner_fd_and_open_fd_survives_rename() {
    if !require_fuse() {
        return;
    }
    let addr = addresses(2);
    let root = tempfile::tempdir().unwrap();
    fs::write(root.path().join("file"), b"hello").unwrap();
    let owner = Node::start("owner", root, addr[0], &[("reader".into(), addr[1])]);
    let mut reader = Node::start(
        "reader",
        tempfile::tempdir().unwrap(),
        addr[1],
        &[("owner".into(), addr[0])],
    );
    let deadline = Instant::now() + Duration::from_secs(8);
    let file = loop {
        if let Ok(f) = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(reader.path().join("file"))
        {
            break f;
        }
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(20));
    };
    let owner_fd_count = || {
        fs::read_dir(format!("/proc/{}/fd", owner.child.id()))
            .unwrap()
            .filter_map(Result::ok)
            .filter_map(|entry| fs::read_link(entry.path()).ok())
            .filter(|path| path.ends_with("file") || path.ends_with("renamed"))
            .count()
    };
    assert!(owner_fd_count() >= 1, "remote open must pin an owner FD");
    fs::rename(owner.path().join("file"), owner.path().join("renamed")).unwrap();
    file.write_at(b"Z", 0).unwrap();
    let mut data = [0; 5];
    assert_eq!(file.read_at(&mut data, 0).unwrap(), 5);
    assert_eq!(&data, b"Zello");
    reader.stop();
    let deadline = Instant::now() + Duration::from_secs(8);
    while owner_fd_count() != 0 {
        assert!(
            Instant::now() < deadline,
            "owner leaked descriptors after peer disconnect"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}
