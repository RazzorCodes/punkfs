//! Real processes, listeners and FUSE mounts for bidirectional node mode.
use super::common::require_fuse;
use punkfs::punk_fs::punk_fs_client::PunkFsClient;
use punkfs::punk_fs::{ListDirectoryRequest, ReadFileRequest, ShutdownRequest};
use punkfs::telemetry::{CORRELATION_HEADER, OperationContext};
use std::fs::{self, File};
use std::io::Write;
use std::net::{SocketAddr, TcpListener};
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

fn addresses(n: usize) -> Vec<SocketAddr> {
    let listeners: Vec<_> = (0..n)
        .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    listeners.iter().map(|s| s.local_addr().unwrap()).collect()
}

#[test]
fn cached_open_truncates_the_moved_guid_not_the_replacement_name() {
    use punkfs::{FsNode, Store, store::StoreApi};
    if !require_fuse() {
        return;
    }
    let addr = addresses(1)[0];
    let owner = Node::start("owner", addr, &[], "name");
    let opener = Store::new_nodes(
        &[("owner".into(), format!("http://{addr}"))],
        FsNode {
            node_id: "client".into(),
        },
    )
    .unwrap();
    let ctx = OperationContext::new();
    let inode = opener
        .list_in(&ctx, "/")
        .unwrap()
        .into_iter()
        .find(|e| e.name == "name")
        .unwrap()
        .inode;
    // Deliberately retain the lookup, as a FUSE client can between LOOKUP and
    // OPEN. The managed owner has a catalog; the caller's path hint is stale.
    fs::rename(owner.path().join("name"), owner.path().join("moved")).unwrap();
    fs::write(owner.path().join("name"), b"replacement").unwrap();
    let _opened = opener
        .open_file_in(&ctx, inode, libc::O_WRONLY | libc::O_TRUNC)
        .unwrap();
    assert!(fs::read(owner.raw("moved")).unwrap().is_empty());
    assert_eq!(fs::read(owner.raw("name")).unwrap(), b"replacement");
}

#[test]
fn peer_creation_and_metadata_updates_are_persisted_without_reader_access() {
    use std::os::unix::fs::PermissionsExt;
    if !require_fuse() {
        return;
    }
    let addr = addresses(2);
    let owner = Node::start("owner", addr[0], &[("reader", addr[1])], "seed");
    let mut reader = Node::start("reader", addr[1], &[("owner", addr[0])], "reader-seed");
    let count = |node: &Node, operation: &str, message: &str| {
        fs::read_to_string(node.logs.path().join("node.jsonl"))
            .unwrap_or_default()
            .lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .filter(|event| {
                event["component"] == "peer.control"
                    && event["operation"] == operation
                    && event["message"] == message
            })
            .count()
    };
    let wait = |check: &dyn Fn() -> bool| {
        let deadline = Instant::now() + Duration::from_secs(8);
        while !check() {
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(20));
        }
    };
    wait(&|| count(&owner, "enroll", "peer enrolled") > 0);
    let before = count(&reader, "punkfs.update", "catalog hint reconciled");
    fs::write(owner.path().join("new"), b"hello").unwrap();
    wait(&|| count(&reader, "punkfs.update", "catalog hint reconciled") > before);
    // After the receiver has catalogued the creation, a handle-less chmod
    // must propagate even though nobody opened the file on the reader.
    let before = count(&reader, "punkfs.modified", "modification hint received");
    let refreshed = count(&reader, "punkfs.update", "catalog hint reconciled");
    fs::set_permissions(owner.path().join("new"), fs::Permissions::from_mode(0o640)).unwrap();
    wait(&|| count(&reader, "punkfs.modified", "modification hint received") > before);
    wait(&|| count(&reader, "punkfs.update", "catalog hint reconciled") > refreshed);
    reader.stop();
    let db = punkfs::db::persistent::PersistentDb::open(&reader.logs.path().join("catalog.redb"))
        .unwrap();
    let entry = db
        .get_by_path("/new")
        .unwrap()
        .expect("peer creation persisted");
    assert_eq!(entry.node_id, "owner");
    assert_eq!(entry.attr.access.mode & 0o777, 0o640);
}

struct Node {
    child: Child,
    root: tempfile::TempDir,
    backing: File,
    logs: tempfile::TempDir,
    addr: SocketAddr,
}
impl Node {
    fn start(id: &str, addr: SocketAddr, peers: &[(&str, SocketAddr)], file: &str) -> Self {
        Self::start_with_level(id, addr, peers, file, "debug")
    }
    fn start_with_level(
        id: &str,
        addr: SocketAddr,
        peers: &[(&str, SocketAddr)],
        file: &str,
        level: &str,
    ) -> Self {
        Self::start_configured(id, addr, peers, file, level, false, None)
    }
    fn start_configured(
        id: &str,
        addr: SocketAddr,
        peers: &[(&str, SocketAddr)],
        file: &str,
        level: &str,
        discovery: bool,
        dbus: Option<&str>,
    ) -> Self {
        let root = tempfile::tempdir().unwrap();
        fs::write(root.path().join(file), id.as_bytes()).unwrap();
        let backing = File::open(root.path()).unwrap();
        let logs = tempfile::tempdir().unwrap();
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_punkfs"));
        if let Some(dbus) = dbus {
            cmd.env("DBUS_SYSTEM_BUS_ADDRESS", dbus);
        }
        if discovery {
            let config = logs.path().join("discovery.toml");
            fs::write(&config, "discovery_interface = \"lo\"\n").unwrap();
            cmd.arg("--config").arg(config);
        }
        cmd.arg(root.path())
            .arg(id)
            .arg("--listen")
            .arg(addr.to_string())
            .arg("--db-path")
            .arg(logs.path().join("catalog.redb"))
            .env("PUNKFS_LOG_DESTINATION", "file")
            .env("PUNKFS_LOG_LEVEL", level)
            .env("PUNKFS_LOG_FILE", logs.path().join("node.jsonl"))
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        for (peer, address) in peers {
            cmd.arg(format!("{peer}=http://{address}"));
        }
        let child = cmd.spawn().unwrap();
        let mut node = Self {
            child,
            root,
            backing,
            logs,
            addr,
        };
        let deadline = Instant::now() + Duration::from_secs(10);
        let rt = tokio::runtime::Runtime::new().unwrap();
        loop {
            assert!(
                node.child.try_wait().unwrap().is_none(),
                "node exited during startup"
            );
            let result = rt.block_on(async {
                let client = PunkFsClient::connect(format!("http://{}", node.addr)).await;
                match client {
                    Ok(mut client) => client
                        .list_directory(ListDirectoryRequest { path: "/".into() })
                        .await
                        .is_ok(),
                    Err(_) => false,
                }
            });
            if result {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "node service did not become ready"
            );
            std::thread::sleep(Duration::from_millis(25));
        }
        node
    }
    fn restart(&mut self, id: &str, peers: &[(&str, SocketAddr)]) {
        assert!(
            self.child.try_wait().unwrap().is_some(),
            "node must be stopped before restart"
        );
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_punkfs"));
        cmd.arg(self.root.path())
            .arg(id)
            .arg("--listen")
            .arg(self.addr.to_string())
            .arg("--db-path")
            .arg(self.logs.path().join("catalog.redb"))
            .env("PUNKFS_LOG_DESTINATION", "file")
            .env("PUNKFS_LOG_FILE", self.logs.path().join("restart.jsonl"))
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        for (peer, addr) in peers {
            cmd.arg(format!("{peer}=http://{addr}"));
        }
        self.child = cmd.spawn().unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        let rt = tokio::runtime::Runtime::new().unwrap();
        loop {
            assert!(
                self.child.try_wait().unwrap().is_none(),
                "node exited during restart"
            );
            // TCP can accept connections before the filesystem is mounted:
            // the node binds the listener first. Wait for a real RPC reply.
            if rt.block_on(async {
                let Ok(mut client) = PunkFsClient::connect(format!("http://{}", self.addr)).await
                else {
                    return false;
                };
                client
                    .list_directory(ListDirectoryRequest { path: "/".into() })
                    .await
                    .is_ok()
            }) {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "node service did not become ready after restart"
            );
            std::thread::sleep(Duration::from_millis(25));
        }
    }
    fn path(&self) -> &Path {
        self.root.path()
    }
    fn raw(&self, path: &str) -> PathBuf {
        PathBuf::from(format!("/proc/self/fd/{}", self.backing.as_raw_fd())).join(path)
    }
    fn stop(&mut self) -> std::process::ExitStatus {
        unsafe {
            libc::kill(self.child.id() as i32, libc::SIGTERM);
        }
        let deadline = Instant::now() + Duration::from_secs(12);
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                return status;
            }
            assert!(Instant::now() < deadline, "node did not stop after SIGTERM");
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}
impl Drop for Node {
    fn drop(&mut self) {
        if self.child.try_wait().ok().flatten().is_none() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
        let _ = Command::new("fusermount3")
            .args(["-u", "-z"])
            .arg(self.root.path())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
}

#[test]
fn manual_address_is_matched_by_the_peers_advertised_id() {
    use redb::{ReadableDatabase, ReadableTable, TableDefinition};
    if !require_fuse() {
        return;
    }
    let addrs = addresses(2);
    let id = uuid::Uuid::new_v4().to_string();
    let mut b = Node::start(&id, addrs[1], &[], "remote-file");
    let mut a = Node::start(
        "manual-test",
        addrs[0],
        &[("outdated-id", addrs[1])],
        "local-file",
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if fs::read(a.path().join("remote-file")).ok().as_deref() == Some(id.as_bytes()) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "manual peer was not matched by advertised ID"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
    assert_eq!(
        fs::read(b.path().join("local-file")).unwrap(),
        b"manual-test"
    );
    assert!(a.stop().success());
    assert!(b.stop().success());
    let db = redb::Database::open(a.logs.path().join("catalog.redb")).unwrap();
    let read = db.begin_read().unwrap();
    let peers = read
        .open_table(TableDefinition::<&str, u8>::new("peer_ids"))
        .unwrap();
    assert!(peers.get(id.as_str()).unwrap().is_some());
    assert!(peers.get("outdated-id").unwrap().is_none());
}

#[test]
fn avahi_enrolls_two_nodes_without_static_peers() {
    if !require_fuse() {
        return;
    }
    if !Command::new("avahi-browse")
        .args(["-t", "_punkfs._tcp"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
    {
        eprintln!("skipping: Avahi browse or daemon unavailable");
        return;
    }
    let ids = [
        uuid::Uuid::new_v4().to_string(),
        uuid::Uuid::new_v4().to_string(),
    ];
    let addrs = addresses(2);
    let a = Node::start_configured(&ids[0], addrs[0], &[], "a-file", "info", true, None);
    let b = Node::start_configured(&ids[1], addrs[1], &[], "b-file", "info", true, None);
    let deadline = Instant::now() + Duration::from_secs(25);
    loop {
        if fs::read(a.path().join("b-file")).ok().as_deref() == Some(ids[1].as_bytes())
            && fs::read(b.path().join("a-file")).ok().as_deref() == Some(ids[0].as_bytes())
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "nodes did not enroll through Avahi"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}

#[test]
fn shutdown_does_not_wait_for_a_stalled_system_bus() {
    use std::os::unix::net::UnixListener;
    if !require_fuse() {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("bus");
    let bus = UnixListener::bind(&socket).unwrap();
    bus.set_nonblocking(true).unwrap();
    let mut node = Node::start_configured(
        "stalled-discovery",
        addresses(1)[0],
        &[],
        "local",
        "info",
        true,
        Some(&format!("unix:path={}", socket.display())),
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    let _stalled_connection = loop {
        match bus.accept() {
            Ok((connection, _)) => break connection,
            Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                assert!(Instant::now() < deadline, "discovery never dialed D-Bus");
                std::thread::sleep(Duration::from_millis(20));
            }
            Err(err) => panic!("accepting D-Bus connection: {err}"),
        }
    };
    let started = Instant::now();
    assert!(node.stop().success());
    assert!(started.elapsed() < Duration::from_secs(5));
}

#[test]
fn graceful_shutdown_commits_fuse_mutations_before_restart_scan() {
    if !require_fuse() {
        return;
    }
    use std::os::unix::fs::MetadataExt;
    let mut node = Node::start("a", addresses(1)[0], &[], "seed");
    let before = node.path().join("before");
    let after = node.path().join("after");
    fs::write(&before, b"data").unwrap();
    let inode = fs::metadata(&before).unwrap().ino();
    fs::rename(&before, &after).unwrap();
    fs::remove_file(node.path().join("seed")).unwrap();
    assert!(node.stop().success());

    let db =
        punkfs::db::persistent::PersistentDb::open(&node.logs.path().join("catalog.redb")).unwrap();
    assert_eq!(db.get_inode("/after").unwrap(), Some(inode));
    assert_eq!(db.get_inode("/before").unwrap(), None);
    assert_eq!(db.get_inode("/seed").unwrap(), None);
    drop(db);
    node.restart("a", &[]);
    assert_eq!(fs::metadata(&after).unwrap().ino(), inode);
    assert_eq!(fs::read(after).unwrap(), b"data");
}

#[test]
fn startup_scan_removes_directory_deleted_while_stopped() {
    if !require_fuse() {
        return;
    }
    let addrs = addresses(1);
    let mut node = Node::start("a", addrs[0], &[], "seed");
    fs::create_dir(node.path().join("offline-delete")).unwrap();
    assert!(node.stop().success());
    fs::remove_dir(node.raw("offline-delete")).unwrap();
    node.restart("a", &[]);
    assert!(!node.path().join("offline-delete").exists());
    assert!(
        !fs::read_dir(node.path())
            .unwrap()
            .any(|e| e.unwrap().file_name() == "offline-delete")
    );
}

#[test]
fn inbound_rename_keeps_owner_inode_after_restart() {
    if !require_fuse() {
        return;
    }
    use std::os::unix::fs::MetadataExt;
    let addrs = addresses(2);
    let mut a = Node::start("a", addrs[0], &[("b", addrs[1])], "before");
    let b = Node::start("b", addrs[1], &[("a", addrs[0])], "b-file");
    let before = fs::metadata(a.path().join("before")).unwrap().ino();
    fs::rename(b.path().join("before"), b.path().join("after")).unwrap();
    assert!(a.stop().success());
    a.restart("a", &[("b", addrs[1])]);
    assert_eq!(fs::metadata(a.path().join("after")).unwrap().ino(), before);
    assert!(!a.path().join("before").exists());
}

#[test]
fn listing_caches_existing_remote_symlinks() {
    if !require_fuse() {
        return;
    }
    let addrs = addresses(2);
    let mut a = Node::start("a", addrs[0], &[("b", addrs[1])], "a.txt");
    std::os::unix::fs::symlink("a.txt", a.raw("existing-link")).unwrap();
    let mut b = Node::start("b", addrs[1], &[("a", addrs[0])], "b.txt");
    wait_event(&b, "enroll", "peer enrolled");
    assert!(
        fs::read_dir(b.path())
            .unwrap()
            .any(|e| e.unwrap().file_name() == "existing-link")
    );
    assert!(a.stop().success());
    let metadata = fs::symlink_metadata(b.path().join("existing-link")).unwrap();
    assert!(metadata.file_type().is_symlink());
    assert!(b.stop().success());
}

#[test]
fn symlink_creation_publishes_and_cross_node_targets_resolve() {
    if !require_fuse() {
        return;
    }
    let addrs = addresses(2);
    let mut a = Node::start("a", addrs[0], &[("b", addrs[1])], "a.txt");
    let mut b = Node::start("b", addrs[1], &[("a", addrs[0])], "b.txt");
    wait_event(&a, "enroll", "peer enrolled");
    wait_event(&b, "enroll", "peer enrolled");
    std::os::unix::fs::symlink("b.txt", a.path().join("link")).unwrap();
    let sent = wait_event(&a, "punkfs.update", "hint admitted");
    let accepted = wait_event(&b, "punkfs.update", "hint received");
    assert_eq!(sent["correlation_id"], accepted["correlation_id"]);
    assert_eq!(
        fs::read_link(b.path().join("link")).unwrap(),
        Path::new("b.txt")
    );
    assert_eq!(fs::read(b.path().join("link")).unwrap(), b"b");
    let client_context = fs::read_to_string(b.logs.path().join("node.jsonl")).unwrap();
    let server_logs = fs::read_to_string(a.logs.path().join("node.jsonl")).unwrap();
    let client = client_context
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .find(|event| event["component"] == "grpc.backing" && event["operation"] == "readlink");
    assert!(
        client.is_none(),
        "reader should not serve the owner's symlink"
    );
    let served = server_logs
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .find(|event| event["component"] == "grpc.backing" && event["operation"] == "readlink")
        .expect("owner logs remote readlink");
    assert!(served["correlation_id"].as_str().is_some());
    assert!(a.stop().success());
    assert!(b.stop().success());
}

#[test]
fn nodes_serve_only_their_own_backing_and_mount_bidirectionally() {
    if !require_fuse() {
        return;
    }
    let addrs = addresses(2);
    let mut a = Node::start("a", addrs[0], &[("b", addrs[1])], "a.txt");
    // A serves local files before B starts.
    assert_eq!(fs::read(a.path().join("a.txt")).unwrap(), b"a");
    let mut b = Node::start("b", addrs[1], &[("a", addrs[0])], "b.txt");
    assert_eq!(fs::read(a.path().join("b.txt")).unwrap(), b"b");
    assert_eq!(fs::read(b.path().join("a.txt")).unwrap(), b"a");
    fs::write(a.path().join("new.txt"), b"owned by a").unwrap();
    let mut file = fs::OpenOptions::new()
        .append(true)
        .open(b.path().join("a.txt"))
        .unwrap();
    file.write_all(b"-remote").unwrap();
    drop(file);
    assert_eq!(fs::read(a.raw("a.txt")).unwrap(), b"a-remote");
    assert!(!b.raw("a.txt").exists());
    assert_eq!(fs::read(b.path().join("new.txt")).unwrap(), b"owned by a");
    assert!(!b.raw("new.txt").exists());

    let rt = tokio::runtime::Runtime::new().unwrap();
    let read_context = OperationContext::new();
    rt.block_on(async {
        let mut client = PunkFsClient::connect(format!("http://{}", a.addr))
            .await
            .unwrap();
        let ctx = OperationContext::new();
        let response = client
            .list_directory(ctx.request(ListDirectoryRequest { path: "/".into() }))
            .await
            .unwrap();
        assert_eq!(
            response
                .metadata()
                .get(CORRELATION_HEADER)
                .unwrap()
                .to_str()
                .unwrap(),
            ctx.id().to_string()
        );
        let names: Vec<_> = response
            .into_inner()
            .entries
            .into_iter()
            .map(|e| e.name)
            .collect();
        assert!(names.contains(&"a.txt".into()));
        assert!(names.contains(&"new.txt".into()));
        assert!(!names.contains(&"b.txt".into()));
        let error = client
            .read_file(read_context.request(ReadFileRequest {
                path: "/b.txt".into(),
                offset: 0,
                length: 100,
                ..Default::default()
            }))
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::NotFound);
        assert_eq!(
            client
                .shutdown(ShutdownRequest {})
                .await
                .unwrap_err()
                .code(),
            tonic::Code::Unimplemented
        );
    });
    assert!(b.stop().success());
    assert!(a.stop().success());
    let logs = fs::read_to_string(a.logs.path().join("node.jsonl")).unwrap();
    let events: Vec<serde_json::Value> = logs
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert!(
        events
            .iter()
            .any(|event| event["component"] == "grpc.backing"
                && event["operation"] == "read"
                && event["severity"] == "warning"
                && event["correlation_id"] == read_context.id().to_string()
                && event["fields"]["node_id"] == "a")
    );
    assert!(
        events
            .iter()
            .any(|e| e["component"] == "operation.completed"
                && e["correlation_id"] == read_context.id().to_string()
                && e["fields"]["stage"] == "rpc_server"
                && e["fields"]["path"] == "/b.txt"
                && e["fields"]["result"] == "error")
    );
    assert!(!logs.contains("owned by a"));
    assert_eq!(fs::read(a.path().join("new.txt")).unwrap(), b"owned by a");
    assert!(!a.path().join("b.txt").exists());
}

fn wait_event(node: &Node, operation: &str, message: &str) -> serde_json::Value {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(text) = fs::read_to_string(node.logs.path().join("node.jsonl")) {
            for line in text.lines() {
                if let Ok(value) = serde_json::from_str::<serde_json::Value>(line)
                    && value["component"] == "peer.control"
                    && value["operation"] == operation
                    && value["message"] == message
                {
                    return value;
                }
            }
        }
        assert!(Instant::now() < deadline, "no {operation} event {message}");
        std::thread::sleep(Duration::from_millis(25));
    }
}

#[test]
fn enrollment_does_not_populate_cache_without_browsing_the_peer() {
    if !require_fuse() {
        return;
    }
    let addrs = addresses(2);
    let mut b = Node::start("b", addrs[1], &[], "b.txt");
    fs::create_dir(b.raw("quiet")).unwrap();
    fs::write(b.raw("quiet/unvisited"), b"private").unwrap();
    let mut a = Node::start("a", addrs[0], &[("b", addrs[1])], "a.txt");
    // Mount setup may browse root. Nothing has requested /quiet on A.
    wait_event(&a, "enroll", "peer enrolled");
    assert!(a.stop().success());
    let db =
        punkfs::db::persistent::PersistentDb::open(&a.logs.path().join("catalog.redb")).unwrap();
    assert_eq!(
        db.get_inode("/quiet/unvisited").unwrap(),
        None,
        "enrollment imported an unvisited subtree"
    );
    assert!(b.stop().success());
}

#[test]
fn creation_is_published_with_the_fuse_correlation_id() {
    if !require_fuse() {
        return;
    }
    let addrs = addresses(2);
    let mut a = Node::start("a", addrs[0], &[("b", addrs[1])], "a.txt");
    let mut b = Node::start("b", addrs[1], &[("a", addrs[0])], "b.txt");
    wait_event(&a, "enroll", "peer enrolled");
    wait_event(&b, "enroll", "peer enrolled");
    fs::write(a.path().join("published.txt"), b"private payload").unwrap();
    let accepted = wait_event(&b, "punkfs.update", "hint received");
    let correlation = accepted["correlation_id"].as_str().unwrap().to_string();
    wait_event(&a, "punkfs.update", "hint admitted");
    let reconciled = wait_event(&b, "punkfs.update", "catalog hint reconciled");
    assert_eq!(reconciled["correlation_id"], correlation);
    assert!(a.stop().success());
    let a_log = fs::read_to_string(a.logs.path().join("node.jsonl")).unwrap();
    let events: Vec<serde_json::Value> = a_log
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert!(
        events
            .iter()
            .any(|e| e["component"] == "filesystem.passthrough"
                && e["operation"] == "create"
                && e["correlation_id"] == correlation)
    );
    assert!(events.iter().any(|e| e["component"] == "peer.control"
        && e["operation"] == "punkfs.update"
        && e["correlation_id"] == correlation));
    assert!(!a_log.contains("private payload"));
    assert!(b.stop().success());
    let db =
        punkfs::db::persistent::PersistentDb::open(&b.logs.path().join("catalog.redb")).unwrap();
    let entry = db
        .get_by_path("/published.txt")
        .unwrap()
        .expect("creation hint reconciles into the database");
    assert_eq!(entry.node_id, "a");
}

#[test]
fn publication_failure_is_correlated_and_info_threshold_filters_debug() {
    if !require_fuse() {
        return;
    }
    let addrs = addresses(2);
    let mut a = Node::start_with_level("a", addrs[0], &[("b", addrs[1])], "a.txt", "info");
    assert_eq!(
        fs::write(a.path().join("private-name"), b"private content")
            .unwrap_err()
            .raw_os_error(),
        Some(libc::ETIMEDOUT)
    );
    let failed = wait_event(&a, "punkfs.exists", "incomplete create answers");
    assert_eq!(failed["severity"], "warning");
    assert!(failed["correlation_id"].as_str().is_some());
    assert!(a.stop().success());
    let log = fs::read_to_string(a.logs.path().join("node.jsonl")).unwrap();
    assert!(!failed.to_string().contains("private-name"));
    assert!(!log.contains("private content"));
    let events: Vec<serde_json::Value> = log
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert!(
        events
            .iter()
            .any(|e| e["component"] == "operation.completed"
                && e["operation"] == "create"
                && e["correlation_id"] == failed["correlation_id"]
                && e["fields"]["path"] == "/private-name"
                && e["fields"]["errno"] == libc::ETIMEDOUT)
    );
    assert!(
        !events
            .iter()
            .any(|event| event["severity"] == "debug" || event["severity"] == "trace")
    );
}

#[test]
fn directory_and_child_metadata_are_fetched_by_browsing() {
    if !require_fuse() {
        return;
    }
    let addrs = addresses(2);
    let mut a = Node::start("a", addrs[0], &[("b", addrs[1])], "a.txt");
    let mut b = Node::start("b", addrs[1], &[("a", addrs[0])], "b.txt");
    wait_event(&b, "enroll", "peer enrolled");
    fs::create_dir(a.path().join("dir")).unwrap();
    fs::OpenOptions::new()
        .append(true)
        .open(a.path().join("a.txt"))
        .unwrap()
        .write_all(b"-modified")
        .unwrap();
    wait_event(&b, "punkfs.update", "hint received");
    assert!(
        fs::read_dir(b.path())
            .unwrap()
            .any(|e| e.unwrap().file_name() == "dir")
    );
    fs::write(a.path().join("dir/new"), b"body").unwrap();
    assert!(
        fs::read_dir(b.path().join("dir"))
            .unwrap()
            .any(|e| e.unwrap().file_name() == "new")
    );
    assert!(a.stop().success());
    let names: Vec<_> = fs::read_dir(b.path().join("dir"))
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    assert!(names.iter().any(|name| name == "new"));
    assert!(b.stop().success());
}

#[test]
fn node_refuses_an_already_covered_directory() {
    if !require_fuse() {
        return;
    }
    let addrs = addresses(2);
    let mut node = Node::start("a", addrs[0], &[], "a.txt");
    let output = Command::new(env!("CARGO_BIN_EXE_punkfs"))
        .arg(node.path())
        .arg("other")
        .arg("--listen")
        .arg(addrs[1].to_string())
        .env("PUNKFS_LOG_DESTINATION", "stderr")
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("already on a FUSE filesystem"));
    assert_eq!(fs::read(node.path().join("a.txt")).unwrap(), b"a");
    assert!(node.stop().success());
}

#[test]
fn bind_failure_does_not_cover_the_backing_directory() {
    if !require_fuse() {
        return;
    }
    let root = tempfile::tempdir().unwrap();
    fs::write(root.path().join("original"), b"safe").unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_punkfs"))
        .arg(root.path())
        .arg("a")
        .arg("--listen")
        .arg(listener.local_addr().unwrap().to_string())
        .env("PUNKFS_LOG_DESTINATION", "stderr")
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert_eq!(fs::read(root.path().join("original")).unwrap(), b"safe");
    assert!(
        !Command::new("mountpoint")
            .arg("-q")
            .arg(root.path())
            .status()
            .unwrap()
            .success()
    );
}

#[test]
fn fresh_remote_listing_supplies_attributes_without_per_child_rpcs() {
    if !require_fuse() {
        return;
    }
    let addr = addresses(2);
    let owner = Node::start("owner", addr[0], &[], "seed");
    fs::create_dir(owner.raw("many")).unwrap();
    for n in 0..30 {
        fs::write(owner.raw(&format!("many/{n:03}")), b"payload").unwrap();
    }
    let reader = Node::start("reader", addr[1], &[("owner", addr[0])], "reader-seed");
    let dir = reader.path().join("many");
    let deadline = Instant::now() + Duration::from_secs(8);
    while !dir.is_dir() {
        assert!(Instant::now() < deadline, "directory was not discovered");
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(fs::read_dir(&dir).unwrap().count(), 30);
    for n in 0..30 {
        assert_eq!(fs::metadata(dir.join(format!("{n:03}"))).unwrap().len(), 7);
    }
    std::thread::sleep(Duration::from_millis(200));
    let events = fs::read_to_string(reader.logs.path().join("node.jsonl")).unwrap();
    let records: Vec<serde_json::Value> = events
        .lines()
        .filter_map(|line| serde_json::from_str(line).ok())
        .collect();
    let list = records
        .iter()
        .filter(|event| {
            event["operation"] == "list_directory"
                && event["fields"]["stage"] == "rpc_client"
                && event["fields"]["path"] == "/many"
        })
        .count();
    let attrs = records
        .iter()
        .filter(|event| {
            event["operation"] == "get_attr"
                && event["fields"]["stage"] == "rpc_client"
                && event["fields"]["path"]
                    .as_str()
                    .is_some_and(|path| path.starts_with("/many/"))
        })
        .count();
    assert!(
        (1..=2).contains(&list),
        "expected one directory fetch, got {list}"
    );
    assert_eq!(
        attrs, 0,
        "listing attributes should avoid child attribute RPCs"
    );
}
