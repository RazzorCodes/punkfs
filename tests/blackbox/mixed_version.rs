use super::{Node, addresses, require_fuse};
use std::{
    fs,
    net::SocketAddr,
    path::Path,
    process::{Command, Stdio},
    time::{Duration, Instant},
};

fn old_node(binary: &Path, root: tempfile::TempDir, addr: SocketAddr, peer: SocketAddr) -> Node {
    let logs = tempfile::tempdir().unwrap();
    let child = Command::new(binary)
        .arg(root.path())
        .arg("old")
        .arg("--listen")
        .arg(addr.to_string())
        .arg("--db-path")
        .arg(logs.path().join("catalog.redb"))
        .arg(format!("new=http://{peer}"))
        .env("PUNKFS_LOG_DESTINATION", "file")
        .env("PUNKFS_LOG_LEVEL", "info")
        .env("PUNKFS_LOG_FILE", logs.path().join("node.jsonl"))
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("start old binary");
    let mut node = Node {
        child,
        root,
        _logs: logs,
    };
    node.wait_ready();
    node
}

#[test]
fn mixed_version_nodes_list_and_read_each_others_files() {
    if !require_fuse() {
        return;
    }
    let Some(binary) = std::env::var_os("PUNKFS_COMPAT_OLD_BIN") else {
        eprintln!("skipping mixed-version test: PUNKFS_COMPAT_OLD_BIN is not set");
        return;
    };
    let addr = addresses(2);
    let old_root = tempfile::tempdir().unwrap();
    let new_root = tempfile::tempdir().unwrap();
    fs::write(old_root.path().join("old-file"), b"old-owner").unwrap();
    fs::write(new_root.path().join("new-file"), b"new-owner").unwrap();
    let old = old_node(Path::new(&binary), old_root, addr[0], addr[1]);
    let new = Node::start("new", new_root, addr[1], &[("old".into(), addr[0])]);
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let on_old = fs::read(old.path().join("new-file"));
        let on_new = fs::read(new.path().join("old-file"));
        if matches!(on_old.as_deref(), Ok(value) if value == b"new-owner")
            && matches!(on_new.as_deref(), Ok(value) if value == b"old-owner")
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "mixed-version cross-node read did not succeed: old={on_old:?}, new={on_new:?}"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(
        fs::read_dir(old.path())
            .unwrap()
            .any(|e| e.unwrap().file_name() == "new-file")
    );
    assert!(
        fs::read_dir(new.path())
            .unwrap()
            .any(|e| e.unwrap().file_name() == "old-file")
    );

    // Exercise publication and reads in both directions after enrollment.
    fs::write(old.path().join("created-old"), b"created-old").unwrap();
    fs::write(new.path().join("created-new"), b"created-new").unwrap();
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let from_old = fs::read(new.path().join("created-old"));
        let from_new = fs::read(old.path().join("created-new"));
        if matches!(from_old.as_deref(), Ok(value) if value == b"created-old")
            && matches!(from_new.as_deref(), Ok(value) if value == b"created-new")
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "mixed-version create/read failed: old={from_old:?}, new={from_new:?}"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}
