use super::{Node, addresses, require_fuse};
use std::{
    fs,
    time::{Duration, Instant},
};

#[test]
fn local_cli_refuses_an_incompatible_catalog_without_deleting_it() {
    use redb::{Database, TableDefinition};
    use std::process::Command;
    let root = tempfile::tempdir().unwrap();
    let state = tempfile::tempdir().unwrap();
    let catalog = state.path().join("catalog.redb");
    fs::write(root.path().join("file"), b"keep").unwrap();
    let db = Database::create(&catalog).unwrap();
    let transaction = db.begin_write().unwrap();
    {
        let mut meta = transaction
            .open_table(TableDefinition::<&str, u64>::new("meta"))
            .unwrap();
        meta.insert("next_inode", 42).unwrap();
    }
    transaction.commit().unwrap();
    drop(db);
    let result = Command::new(env!("CARGO_BIN_EXE_punkfs"))
        .arg(root.path())
        .arg("local")
        .arg("--db-path")
        .arg(&catalog)
        .env("PUNKFS_LOG_DESTINATION", "stderr")
        .output()
        .unwrap();
    assert!(!result.status.success());
    assert!(String::from_utf8_lossy(&result.stderr).contains("incompatible punkfs catalog schema"));
    assert!(catalog.exists());
    assert_eq!(fs::read(root.path().join("file")).unwrap(), b"keep");
}

fn cpu_ticks(node: &Node) -> Option<u64> {
    let stat = fs::read_to_string(format!("/proc/{}/stat", node.child.id())).ok()?;
    let fields: Vec<_> = stat.split_whitespace().collect();
    Some(fields.get(13)?.parse::<u64>().ok()? + fields.get(14)?.parse::<u64>().ok()?)
}

fn rpc_count(node: &Node, operation: &str, path: &str) -> usize {
    fs::read_to_string(node._logs.path().join("node.jsonl"))
        .unwrap_or_default()
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .filter(|event| {
            event["component"] == "operation.completed"
                && event["operation"] == operation
                && event["fields"]["stage"] == "rpc_client"
                && event["fields"]["path"]
                    .as_str()
                    .is_some_and(|value| value.starts_with(path))
        })
        .count()
}

#[test]
fn fresh_directory_and_attributes_avoid_per_file_remote_rpcs() {
    if !require_fuse() {
        return;
    }
    let addresses = addresses(2);
    let root = tempfile::tempdir().unwrap();
    fs::create_dir(root.path().join("large")).unwrap();
    for n in 0..831 {
        fs::write(root.path().join(format!("large/{n:03}")), b"abc").unwrap();
    }
    let _owner = Node::start("owner", root, addresses[0], &[]);
    let reader = Node::start_with_cache(
        "reader",
        tempfile::tempdir().unwrap(),
        addresses[1],
        &[("owner".into(), addresses[0])],
        Some((5000, 2048)),
    );
    let dir = reader.path().join("large");
    let deadline = Instant::now() + Duration::from_secs(8);
    while !dir.is_dir() {
        assert!(Instant::now() < deadline, "directory never appeared");
        std::thread::sleep(Duration::from_millis(20));
    }
    // Run the real command before warming the directory listing. GNU ls may
    // request extended attributes as well as the metadata measured below.
    let xattr_before = rpc_count(&reader, "list_xattr", "/large/");
    let cpu_before = cpu_ticks(&reader);
    let ls_start = Instant::now();
    let output = std::process::Command::new("ls")
        .args(["-la", "--color=never"])
        .arg(&dir)
        .output()
        .unwrap();
    let ls_elapsed = ls_start.elapsed();
    let cpu_delta = cpu_ticks(&reader)
        .zip(cpu_before)
        .map(|(end, start)| end - start);
    assert!(
        output.status.success(),
        "ls -la failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&output.stdout).lines().count(), 834);
    std::thread::sleep(Duration::from_millis(200));
    let xattr_calls = rpc_count(&reader, "list_xattr", "/large/") - xattr_before;
    eprintln!(
        "cold ls -la: 831 files in {ls_elapsed:?}, {xattr_calls} list_xattr RPCs, {cpu_delta:?} reader CPU ticks"
    );

    let cpu_before = cpu_ticks(&reader);
    let start = Instant::now();
    assert_eq!(fs::read_dir(&dir).unwrap().count(), 831);
    for n in 0..831 {
        assert_eq!(fs::metadata(dir.join(format!("{n:03}"))).unwrap().len(), 3);
    }
    let elapsed = start.elapsed();
    let cpu_delta = cpu_ticks(&reader)
        .zip(cpu_before)
        .map(|(end, start)| end - start);
    std::thread::sleep(Duration::from_millis(200));
    let calls = rpc_count(&reader, "list_directory", "/large");
    let max_calls = 2 + ((elapsed + ls_elapsed).as_millis() / 5000) as usize;
    assert!(
        calls <= max_calls,
        "directory was fetched {calls} times in {elapsed:?}; expected at most {max_calls}"
    );
    let attr_calls = rpc_count(&reader, "get_attr", "/large/");
    eprintln!(
        "metadata scan: 831 files in {elapsed:?}, {calls} directory RPCs, {attr_calls} attribute RPCs, {cpu_delta:?} reader CPU ticks"
    );
    assert!(
        attr_calls <= max_calls,
        "listed attributes were fetched per child: {attr_calls}"
    );
}

#[test]
fn repeated_reads_do_not_extend_attribute_freshness() {
    if !require_fuse() {
        return;
    }
    let addresses = addresses(2);
    let root = tempfile::tempdir().unwrap();
    fs::write(root.path().join("file"), b"old").unwrap();
    let backing = fs::OpenOptions::new()
        .write(true)
        .open(root.path().join("file"))
        .unwrap();
    let _owner = Node::start("owner", root, addresses[0], &[]);
    let reader = Node::start_with_cache(
        "reader",
        tempfile::tempdir().unwrap(),
        addresses[1],
        &[("owner".into(), addresses[0])],
        Some((700, 128)),
    );
    let file = reader.path().join("file");
    let deadline = Instant::now() + Duration::from_secs(8);
    while fs::metadata(&file).is_err() {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(fs::metadata(&file).unwrap().len(), 3);
    backing.set_len(12).unwrap();
    for _ in 0..3 {
        std::thread::sleep(Duration::from_millis(100));
        assert_eq!(fs::metadata(&file).unwrap().len(), 3);
    }
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(
        fs::metadata(&file).unwrap().len(),
        12,
        "reads must not extend freshness"
    );
}

fn restart_reader(reader: &mut Node, addr: std::net::SocketAddr, owner: std::net::SocketAddr) {
    use std::process::{Command, Stdio};
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_punkfs"));
    cmd.arg("--config")
        .arg(reader._logs.path().join("cache.toml"))
        .arg(reader.path())
        .arg("reader")
        .arg("--listen")
        .arg(addr.to_string())
        .arg("--db-path")
        .arg(reader._logs.path().join("catalog.redb"))
        .arg(format!("owner=http://{owner}"))
        .env("PUNKFS_LOG_DESTINATION", "file")
        .env("PUNKFS_LOG_LEVEL", "debug")
        .env("PUNKFS_LOG_FILE", reader._logs.path().join("restart.jsonl"))
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    reader.child = cmd.spawn().unwrap();
    reader.wait_ready();
}

#[test]
fn restart_does_not_treat_persisted_attributes_as_fresh() {
    if !require_fuse() {
        return;
    }
    let addresses = addresses(2);
    let root = tempfile::tempdir().unwrap();
    fs::write(root.path().join("file"), b"old").unwrap();
    let backing = fs::OpenOptions::new()
        .write(true)
        .open(root.path().join("file"))
        .unwrap();
    let _owner = Node::start("owner", root, addresses[0], &[]);
    let mut reader = Node::start_with_cache(
        "reader",
        tempfile::tempdir().unwrap(),
        addresses[1],
        &[("owner".into(), addresses[0])],
        Some((5000, 128)),
    );
    let path = reader.path().join("file");
    let deadline = Instant::now() + Duration::from_secs(8);
    while fs::metadata(&path).is_err() {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(fs::metadata(&path).unwrap().len(), 3);
    reader.stop();
    backing.set_len(14).unwrap();
    restart_reader(&mut reader, addresses[1], addresses[0]);
    assert_eq!(
        fs::metadata(&path).unwrap().len(),
        14,
        "persisted attributes must not be treated as fresh after restart"
    );
}

#[test]
fn offline_restart_browses_last_known_names_but_cannot_read_data() {
    if !require_fuse() {
        return;
    }
    let addresses = addresses(2);
    let root = tempfile::tempdir().unwrap();
    fs::create_dir(root.path().join("photos")).unwrap();
    fs::write(root.path().join("photos/file"), b"data").unwrap();
    let mut owner = Node::start("owner", root, addresses[0], &[]);
    let mut reader = Node::start_with_cache(
        "reader",
        tempfile::tempdir().unwrap(),
        addresses[1],
        &[("owner".into(), addresses[0])],
        Some((250, 128)),
    );
    let file = reader.path().join("photos/file");
    let deadline = Instant::now() + Duration::from_secs(8);
    while fs::read(&file).ok().as_deref() != Some(b"data") {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(20));
    }
    reader.stop();
    owner.stop();
    restart_reader(&mut reader, addresses[1], addresses[0]);
    let names: Vec<_> = fs::read_dir(reader.path().join("photos"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    assert_eq!(names, vec![std::ffi::OsString::from("file")]);
    assert!(
        fs::read(&file).is_err(),
        "owner is down; cached metadata is not file data"
    );
}

#[test]
fn create_revalidates_the_parent_instead_of_trusting_a_fresh_empty_listing() {
    if !require_fuse() {
        return;
    }
    use std::os::fd::AsRawFd;
    let addresses = addresses(2);
    let root = tempfile::tempdir().unwrap();
    let backing = fs::File::open(root.path()).unwrap();
    let _owner = Node::start("owner", root, addresses[0], &[]);
    let reader = Node::start_with_cache(
        "reader",
        tempfile::tempdir().unwrap(),
        addresses[1],
        &[("owner".into(), addresses[0])],
        Some((5000, 128)),
    );
    // Populate the reader's fresh empty root, then bypass punkfs notifications.
    let _ = fs::read_dir(reader.path()).unwrap().collect::<Vec<_>>();
    fs::write(
        format!("/proc/self/fd/{}/new", backing.as_raw_fd()),
        b"owner",
    )
    .unwrap();
    let result = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(reader.path().join("new"));
    assert_eq!(result.unwrap_err().raw_os_error(), Some(libc::EEXIST));
}

#[test]
fn collision_resolved_to_other_owner_uses_its_own_inode_and_bytes() {
    if !require_fuse() {
        return;
    }
    use std::os::{fd::AsRawFd, unix::fs::MetadataExt};
    let addresses = addresses(3);
    let root_a = tempfile::tempdir().unwrap();
    let root_b = tempfile::tempdir().unwrap();
    fs::write(root_a.path().join("same"), b"first-owner").unwrap();
    let backing_a = fs::File::open(root_a.path()).unwrap();
    let backing_b = fs::File::open(root_b.path()).unwrap();
    let _a = Node::start("a", root_a, addresses[0], &[]);
    let _b = Node::start("b", root_b, addresses[1], &[]);
    let reader = Node::start_with_cache(
        "reader",
        tempfile::tempdir().unwrap(),
        addresses[2],
        &[("a".into(), addresses[0]), ("b".into(), addresses[1])],
        Some((300, 128)),
    );
    let file = reader.path().join("same");
    let deadline = Instant::now() + Duration::from_secs(8);
    while fs::read(&file).ok().as_deref() != Some(b"first-owner") {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(20));
    }
    let first_inode = fs::metadata(&file).unwrap().ino();
    fs::write(
        format!("/proc/self/fd/{}/same", backing_b.as_raw_fd()),
        b"second-owner",
    )
    .unwrap();
    std::thread::sleep(Duration::from_millis(350));
    assert_eq!(
        fs::metadata(&file).unwrap_err().raw_os_error(),
        Some(libc::EIO)
    );
    fs::remove_file(format!("/proc/self/fd/{}/same", backing_a.as_raw_fd())).unwrap();
    std::thread::sleep(Duration::from_millis(350));
    assert_eq!(fs::read(&file).unwrap(), b"second-owner");
    assert_ne!(fs::metadata(&file).unwrap().ino(), first_inode);
}

#[test]
fn rmdir_revalidates_a_stale_nonempty_directory() {
    if !require_fuse() {
        return;
    }
    use std::os::fd::AsRawFd;
    let root = tempfile::tempdir().unwrap();
    fs::create_dir(root.path().join("dir")).unwrap();
    fs::write(root.path().join("dir/file"), b"file").unwrap();
    let backing = fs::File::open(root.path()).unwrap();
    let node = Node::start_with_cache("owner", root, addresses(1)[0], &[], Some((5000, 128)));
    let dir = node.path().join("dir");
    assert_eq!(fs::read_dir(&dir).unwrap().count(), 1);
    fs::remove_file(format!("/proc/self/fd/{}/dir/file", backing.as_raw_fd())).unwrap();
    fs::remove_dir(&dir).expect("rmdir must not trust the stale nonempty snapshot");
}

#[test]
fn descriptor_write_invalidates_fresh_browsing_attributes() {
    if !require_fuse() {
        return;
    }
    let address = addresses(1)[0];
    let root = tempfile::tempdir().unwrap();
    fs::write(root.path().join("file"), b"abc").unwrap();
    let node = Node::start_with_cache("owner", root, address, &[], Some((5000, 128)));
    let file = node.path().join("file");
    assert_eq!(fs::metadata(&file).unwrap().len(), 3);
    fs::write(&file, b"longer-content").unwrap();
    assert_eq!(fs::metadata(&file).unwrap().len(), 14);
}

#[test]
fn local_only_cli_honors_configured_cache_ttl() {
    if !require_fuse() {
        return;
    }
    use std::os::fd::AsRawFd;
    use std::process::{Command, Stdio};
    let root = tempfile::tempdir().unwrap();
    fs::write(root.path().join("first"), b"a").unwrap();
    let backing = fs::File::open(root.path()).unwrap();
    let logs = tempfile::tempdir().unwrap();
    let config = logs.path().join("cache.toml");
    fs::write(&config, "cache_ttl_ms = 700\ncache_max_entries = 32\n").unwrap();
    let child = Command::new(env!("CARGO_BIN_EXE_punkfs"))
        .arg("--config")
        .arg(config)
        .arg(root.path())
        .arg("local-only")
        .arg("--db-path")
        .arg(logs.path().join("catalog.redb"))
        .env("PUNKFS_LOG_DESTINATION", "file")
        .env("PUNKFS_LOG_FILE", logs.path().join("node.jsonl"))
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut node = Node {
        child,
        root,
        _logs: logs,
    };
    node.wait_ready();
    let names = || {
        fs::read_dir(node.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect::<std::collections::BTreeSet<_>>()
    };
    assert_eq!(names(), [std::ffi::OsString::from("first")].into());
    fs::write(
        format!("/proc/self/fd/{}/second", backing.as_raw_fd()),
        b"b",
    )
    .unwrap();
    assert_eq!(names(), [std::ffi::OsString::from("first")].into());
    std::thread::sleep(Duration::from_millis(750));
    assert_eq!(
        names(),
        [
            std::ffi::OsString::from("first"),
            std::ffi::OsString::from("second")
        ]
        .into()
    );
}
