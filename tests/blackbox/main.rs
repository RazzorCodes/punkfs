//! Blackbox tests: start the real `punkfs` node processes autonomously —
//! the same way `scripts/playground.sh` does — and let them drive several
//! scenarios as a test. These assert the endgame behaviour (a folder built
//! from several remote folders, changes on one visible in the others,
//! working as a normal folder). They may all fail: we are building the
//! implementation toward them.
//!
//! Each scenario is a whole-session run: spawn N real node binaries over
//! real backing dirs wired as peers, wait until they are up, perform the
//! operations the playground documents, and assert the merged view end to
//! end. No synthetic in-process mocks; the real binaries are the system
//! under test.

mod fanout;
mod heartbeat;
#[path = "jackrabbit.rs"]
mod jackrabbit_wire;
mod listing_telemetry;
mod metadata_cache;
mod missing_directory;
mod mixed_version;
mod operation_events;
mod shared_mount;
mod work_connector;
mod work_pair;

#[path = "../posix_contract/mod.rs"]
mod posix_contract;

use std::net::{SocketAddr, TcpListener};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

/// Whether a real FUSE mount is usable here (blackbox drives real nodes that
/// mount). Skip when it is not, so the suite neither fails nor leaves
/// half-mounted state on a machine without FUSE.
fn require_fuse() -> bool {
    if Path::new("/dev/fuse").exists()
        && std::env::var_os("PATH")
            .map(|p| std::env::split_paths(&p).any(|d| d.join("fusermount3").exists()))
            .unwrap_or(false)
    {
        return true;
    }
    eprintln!("skipping: /dev/fuse or fusermount3 unavailable");
    false
}

/// A running `punkfs` node: covers its own backing directory, mounts a FUSE
/// view of its own + peers' files, and serves its peers over grpc.
struct Node {
    child: Child,
    root: tempfile::TempDir,
    _logs: tempfile::TempDir,
}

impl Node {
    /// Start a node whose backing root is `root` (pre-seeded by the test),
    /// with `id`, listening on `addr`, peered with the given `(id, addr)`
    /// pairs (ids unique and distinct from `id`).
    fn start(
        id: &str,
        root: tempfile::TempDir,
        addr: SocketAddr,
        peers: &[(String, SocketAddr)],
    ) -> Self {
        Self::start_with_cache(id, root, addr, peers, None)
    }

    fn start_with_cache(
        id: &str,
        root: tempfile::TempDir,
        addr: SocketAddr,
        peers: &[(String, SocketAddr)],
        cache: Option<(u64, usize)>,
    ) -> Self {
        Self::start_configured(id, root, addr, peers, cache, false)
    }

    fn start_configured(
        id: &str,
        root: tempfile::TempDir,
        addr: SocketAddr,
        peers: &[(String, SocketAddr)],
        cache: Option<(u64, usize)>,
        discovery: bool,
    ) -> Self {
        let logs = tempfile::tempdir().expect("separate log directory");
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_punkfs"));
        if discovery {
            let cfg = logs.path().join("discovery.toml");
            std::fs::write(&cfg, "discovery_interface = \"lo\"\n").unwrap();
            cmd.arg("--config").arg(cfg);
        }
        if let Some((ttl_ms, max_entries)) = cache {
            let cfg = logs.path().join("cache.toml");
            std::fs::write(
                &cfg,
                format!("cache_ttl_ms = {ttl_ms}\ncache_max_entries = {max_entries}\n"),
            )
            .unwrap();
            cmd.arg("--config").arg(cfg);
        }
        cmd.arg(root.path())
            .arg(id)
            .arg("--listen")
            .arg(addr.to_string())
            .arg("--db-path")
            .arg(logs.path().join("catalog.redb"))
            .env("PUNKFS_LOG_DESTINATION", "file")
            .env("PUNKFS_LOG_LEVEL", "debug")
            .env("PUNKFS_LOG_FILE", logs.path().join("node.jsonl"))
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        for (peer_id, peer_addr) in peers {
            cmd.arg(format!("{peer_id}={}", url(*peer_addr)));
        }
        let child = cmd.spawn().expect("spawn punkfs node");
        let mut node = Self {
            child,
            root,
            _logs: logs,
        };
        node.wait_ready();
        node
    }

    /// The backing directory / FUSE mount point (the node covers its own
    /// root, so backing == mount view for local files).
    fn path(&self) -> &Path {
        self.root.path()
    }

    fn wait_ready(&mut self) {
        let deadline = Instant::now() + Duration::from_secs(15);
        let target = std::fs::canonicalize(self.root.path()).unwrap();
        while Instant::now() < deadline {
            if self.child.try_wait().ok().flatten().is_some() {
                panic!("node exited during startup");
            }
            let mounted = std::fs::read_to_string("/proc/self/mountinfo")
                .unwrap_or_default()
                .lines()
                .filter_map(|line| line.split_once(" - "))
                .any(|(left, right)| {
                    left.split_whitespace().nth(4) == target.to_str()
                        && right
                            .split_whitespace()
                            .next()
                            .is_some_and(|kind| kind.starts_with("fuse"))
                });
            if mounted && std::fs::read_dir(&target).is_ok() {
                return;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        panic!("node never mounted at {}", target.display());
    }

    fn stop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = Command::new("fusermount3")
            .args(["-u", "-z"])
            .arg(self.root.path())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        if self.child.try_wait().ok().flatten().is_none() {
            self.stop();
        }
    }
}

fn url(addr: SocketAddr) -> String {
    format!("http://{addr}")
}

#[test]
fn jackrabbit_folder_pull_and_fail_closed_create() {
    if !require_fuse() {
        return;
    }
    let addr = addresses(4);
    let aroot = tempfile::tempdir().unwrap();
    let broot = tempfile::tempdir().unwrap();
    std::fs::create_dir(broot.path().join("remote")).unwrap();
    std::fs::write(broot.path().join("remote/data"), b"from-b").unwrap();
    let a = Node::start("a", aroot, addr[0], &[("b".into(), addr[1])]);
    let mut b = Node::start("b", broot, addr[1], &[("a".into(), addr[0])]);
    let deadline = Instant::now() + Duration::from_secs(8);
    while !std::fs::read_dir(a.path())
        .unwrap()
        .any(|e| e.unwrap().file_name() == "remote")
    {
        assert!(Instant::now() < deadline, "folder pull never completed");
        std::thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(
        std::fs::read(a.path().join("remote/data")).unwrap(),
        b"from-b"
    );
    std::fs::File::create_new(a.path().join("fresh")).unwrap();
    assert_eq!(
        std::fs::File::create_new(b.path().join("fresh"))
            .unwrap_err()
            .raw_os_error(),
        Some(libc::EEXIST)
    );
    // Both may conservatively decline a simultaneous claim, but both must not win.
    let gate = std::sync::Barrier::new(2);
    let create = |root: &Path| {
        gate.wait();
        std::fs::File::create_new(root.join("race"))
    };
    std::thread::scope(|s| {
        let left = s.spawn(|| create(a.path()));
        let right = create(b.path());
        let left = left.join().unwrap();
        assert!(!(left.is_ok() && right.is_ok()));
        for err in [left, right].into_iter().filter_map(Result::err) {
            assert_eq!(err.raw_os_error(), Some(libc::EEXIST));
        }
    });
    b.stop();
    assert_eq!(
        std::fs::File::create_new(a.path().join("offline"))
            .unwrap_err()
            .raw_os_error(),
        Some(libc::ETIMEDOUT)
    );
}

/// Reserve `n` distinct loopback ports.
fn addresses(n: usize) -> Vec<SocketAddr> {
    let listeners: Vec<_> = (0..n)
        .map(|_| TcpListener::bind("127.0.0.1:0").expect("bind"))
        .collect();
    listeners.iter().map(|s| s.local_addr().unwrap()).collect()
}

/// The `(id, addr)` wiring for the peers of node `i` in an `n`-node start.
fn peers(i: usize, n: usize, ids: &[String], addrs: &[SocketAddr]) -> Vec<(String, SocketAddr)> {
    (0..n)
        .filter(|j| *j != i)
        .map(|j| (ids[j].clone(), addrs[j]))
        .collect()
}

/// Exercise a remote-owned file through a real two-node process deployment.
fn run_posix(contract: fn(&Path), mode: u32) {
    if !require_fuse() {
        return;
    }
    use std::os::unix::fs::PermissionsExt;
    let addrs = addresses(2);
    let first = tempfile::tempdir().unwrap();
    let second = tempfile::tempdir().unwrap();
    std::fs::write(first.path().join("data"), b"abcdef").unwrap();
    std::fs::write(first.path().join("other"), b"other").unwrap();
    std::fs::set_permissions(
        first.path().join("data"),
        std::fs::Permissions::from_mode(mode),
    )
    .unwrap();
    let mut a = Node::start("a", first, addrs[0], &[("b".into(), addrs[1])]);
    let mut b = Node::start("b", second, addrs[1], &[("a".into(), addrs[0])]);
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if std::fs::symlink_metadata(b.path().join("data")).is_ok() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "remote file never became visible"
        );
        std::thread::sleep(Duration::from_millis(25));
    }
    contract(b.path());
    b.stop();
    a.stop();
}

macro_rules! posix_contracts {
    ($($name:ident => $contract:ident $(, mode = $mode:expr)?;)+) => {$ (
        #[test]
        fn $name() { posix_contracts!(@run $contract $(, $mode)?); }
    )+};
    (@run $contract:ident, $mode:expr) => { run_posix(posix_contract::$contract, $mode) };
    (@run $contract:ident) => { run_posix(posix_contract::$contract, 0o600) };
}

posix_contracts! {
    blackbox_remote_truncate => truncate;
    blackbox_remote_chmod => mode;
    blackbox_remote_nanosecond_timestamps => timestamps;
    blackbox_remote_epoch_timestamp_is_preserved => epoch_timestamp;
    blackbox_remote_pre_epoch_timestamp_and_omit => timestamp_before_epoch_and_omit;
    blackbox_open_handle_after_unlink => open_handle_unlink;
    blackbox_open_handle_after_rename => open_handle_rename;
    blackbox_open_handle_after_destination_replacement => open_handle_replaced_destination;
    blackbox_zero_mode_is_reported => permissions, mode = 0;
    blackbox_access_denies_mode_zero => access_checks, mode = 0;
    blackbox_access_denies_without_execute_bits => access_executable;
    blackbox_owner_can_retain_ownership => ownership;
    blackbox_hard_links_share_identity => hard_link;
    blackbox_local_hard_links_share_identity => local_hard_link;
    blackbox_fifo_is_a_fifo => fifo;
    blackbox_fifo_transfers_bytes => fifo_exchange;
    blackbox_user_extended_attributes_round_trip => xattr;
    blackbox_directory_extended_attributes_round_trip => directory_xattr;
    blackbox_xattr_flags_and_buffers_match_linux => xattr_flags_and_buffers;
    blackbox_list_extended_attributes => xattr_list;
    blackbox_posix_acl_round_trips => acl_roundtrip;
    blackbox_non_utf8_filename_round_trips => byte_filename;
    blackbox_new_files_and_directories_can_be_created => create_file_and_directory;
    blackbox_symlinks_follow_normal_rules => symlink_semantics;
    blackbox_concurrent_append_is_atomic => concurrent_append;
    blackbox_concurrent_exclusive_create_has_one_winner => concurrent_create_exclusive;
    blackbox_advisory_locks_exclude_other_open_files => advisory_lock;
    blackbox_fsync_and_fdatasync_are_usable => fsync_data;
    blackbox_mmap_reads_file_contents => mmap_read;
    blackbox_rename_nonempty_directory_preserves_both => rename_nonempty;
    blackbox_rename_noreplace_preserves_existing_file => rename_noreplace;
    blackbox_rename_exchange_swaps_files => rename_exchange;
}

#[test]
fn blackbox_cross_owner_exchange_is_refused_without_data_loss() {
    use std::os::unix::ffi::OsStrExt;
    if !require_fuse() {
        return;
    }
    let addrs = addresses(2);
    let first = tempfile::tempdir().unwrap();
    let second = tempfile::tempdir().unwrap();
    std::fs::write(first.path().join("remote"), b"remote").unwrap();
    std::fs::write(second.path().join("local"), b"local").unwrap();
    let mut a = Node::start("a", first, addrs[0], &[("b".into(), addrs[1])]);
    let mut b = Node::start("b", second, addrs[1], &[("a".into(), addrs[0])]);
    let deadline = Instant::now() + Duration::from_secs(10);
    while std::fs::metadata(b.path().join("remote")).is_err() {
        assert!(Instant::now() < deadline, "remote file not visible");
        std::thread::sleep(Duration::from_millis(20));
    }
    let local = std::ffi::CString::new(b.path().join("local").as_os_str().as_bytes()).unwrap();
    let remote = std::ffi::CString::new(b.path().join("remote").as_os_str().as_bytes()).unwrap();
    assert_eq!(
        unsafe {
            libc::renameat2(
                libc::AT_FDCWD,
                local.as_ptr(),
                libc::AT_FDCWD,
                remote.as_ptr(),
                libc::RENAME_EXCHANGE,
            )
        },
        -1
    );
    assert_eq!(
        std::io::Error::last_os_error().raw_os_error(),
        Some(libc::EXDEV)
    );
    assert_eq!(std::fs::read(b.path().join("local")).unwrap(), b"local");
    assert_eq!(std::fs::read(a.path().join("remote")).unwrap(), b"remote");
    b.stop();
    a.stop();
}

#[test]
fn blackbox_remote_exchange_directories_keeps_subtree_inodes() {
    if !require_fuse() {
        return;
    }
    let addrs = addresses(2);
    let first = tempfile::tempdir().unwrap();
    let second = tempfile::tempdir().unwrap();
    for (name, value) in [
        ("exchange-left", b"left".as_slice()),
        ("exchange-right", b"right".as_slice()),
    ] {
        let path = first.path().join(name).join("nested");
        std::fs::create_dir_all(&path).unwrap();
        std::fs::write(path.join("file"), value).unwrap();
    }
    let mut a = Node::start("a", first, addrs[0], &[("b".into(), addrs[1])]);
    let mut b = Node::start("b", second, addrs[1], &[("a".into(), addrs[0])]);
    let deadline = Instant::now() + Duration::from_secs(10);
    while std::fs::metadata(b.path().join("exchange-left/nested/file")).is_err() {
        assert!(Instant::now() < deadline, "directory not visible");
        std::thread::sleep(Duration::from_millis(20));
    }
    posix_contract::rename_exchange_directories(b.path());
    b.stop();
    a.stop();
}

#[test]
fn blackbox_remote_fifo_receives_owner_backing_bytes() {
    use std::io::Write;
    use std::os::fd::AsRawFd;
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::OpenOptionsExt;
    if !require_fuse() {
        return;
    }
    let addrs = addresses(2);
    let first = tempfile::tempdir().unwrap();
    let second = tempfile::tempdir().unwrap();
    let path = first.path().join("preseeded-fifo");
    let name = std::ffi::CString::new(path.as_os_str().as_bytes()).unwrap();
    assert_eq!(unsafe { libc::mkfifo(name.as_ptr(), 0o600) }, 0);
    // Pin the owner's original backing directory before its node covers it.
    let backing = std::fs::File::open(first.path()).unwrap();
    let mut a = Node::start("a", first, addrs[0], &[("b".into(), addrs[1])]);
    let mut b = Node::start("b", second, addrs[1], &[("a".into(), addrs[0])]);
    let deadline = Instant::now() + Duration::from_secs(10);
    while std::fs::symlink_metadata(b.path().join("preseeded-fifo")).is_err() {
        assert!(Instant::now() < deadline, "FIFO not published");
        std::thread::sleep(Duration::from_millis(20));
    }
    let owner = std::thread::spawn(move || {
        let path = format!("/proc/self/fd/{}/preseeded-fifo", backing.as_raw_fd());
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            match std::fs::OpenOptions::new()
                .write(true)
                .custom_flags(libc::O_NONBLOCK)
                .open(&path)
            {
                Ok(mut writer) => {
                    writer.write_all(b"message").unwrap();
                    break true;
                }
                Err(err)
                    if err.raw_os_error() == Some(libc::ENXIO) && Instant::now() < deadline =>
                {
                    std::thread::sleep(Duration::from_millis(10))
                }
                Err(_) => break false,
            }
        }
    });
    let result = std::panic::catch_unwind(|| posix_contract::fifo_read_preseeded(b.path()));
    let wrote = owner.join().unwrap();
    b.stop();
    a.stop();
    result.unwrap();
    assert!(
        wrote,
        "owner's backing writer must connect to remote reader"
    );
}

#[test]
fn blackbox_owner_ids_match_backing_even_when_gid_is_zero() {
    if !require_fuse() {
        return;
    }
    use std::os::unix::fs::MetadataExt;
    let addrs = addresses(2);
    let first = tempfile::tempdir().unwrap();
    let second = tempfile::tempdir().unwrap();
    let data = first.path().join("data");
    std::fs::write(&data, b"abcdef").unwrap();
    let raw = std::ffi::CString::new(data.as_os_str().as_encoded_bytes()).unwrap();
    if unsafe { libc::chown(raw.as_ptr(), u32::MAX, 0) } != 0 {
        let err = std::io::Error::last_os_error();
        if err.raw_os_error() == Some(libc::EPERM) {
            eprintln!("skipping gid-zero ownership test: no permission to set backing gid 0");
            return;
        }
        panic!("set backing gid: {err}");
    }
    let expected = std::fs::metadata(data).unwrap();
    let mut a = Node::start("a", first, addrs[0], &[("b".into(), addrs[1])]);
    let mut b = Node::start("b", second, addrs[1], &[("a".into(), addrs[0])]);
    let deadline = Instant::now() + Duration::from_secs(10);
    while std::fs::symlink_metadata(b.path().join("data")).is_err() {
        assert!(
            Instant::now() < deadline,
            "remote file never became visible"
        );
        std::thread::sleep(Duration::from_millis(25));
    }
    posix_contract::uid_gid_match(b.path(), expected.uid(), expected.gid());
    b.stop();
    a.stop();
}

fn seeded_xattr_case(contract: fn(&Path)) {
    if !require_fuse() {
        return;
    }
    let addrs = addresses(2);
    let first = tempfile::tempdir().unwrap();
    let second = tempfile::tempdir().unwrap();
    std::fs::write(first.path().join("data"), b"abcdef").unwrap();
    if let Err(err) = posix_contract::seed_xattr(&first.path().join("data")) {
        if matches!(
            err.raw_os_error(),
            Some(libc::EOPNOTSUPP) | Some(libc::EPERM)
        ) {
            eprintln!("skipping xattr: backing does not support it: {err}");
            return;
        }
        panic!("seed xattr: {err}");
    }
    let mut a = Node::start("a", first, addrs[0], &[("b".into(), addrs[1])]);
    let mut b = Node::start("b", second, addrs[1], &[("a".into(), addrs[0])]);
    let deadline = Instant::now() + Duration::from_secs(10);
    while std::fs::symlink_metadata(b.path().join("data")).is_err() {
        assert!(
            Instant::now() < deadline,
            "remote file never became visible"
        );
        std::thread::sleep(Duration::from_millis(25));
    }
    contract(b.path());
    b.stop();
    a.stop();
}

#[test]
fn blackbox_existing_user_xattr_can_be_read_listed_and_removed() {
    seeded_xattr_case(posix_contract::seeded_xattr);
}
#[test]
fn blackbox_existing_user_xattr_can_be_listed() {
    seeded_xattr_case(posix_contract::seeded_xattr_list);
}
#[test]
fn blackbox_existing_user_xattr_can_be_removed() {
    seeded_xattr_case(posix_contract::seeded_xattr_remove);
}

#[test]
fn blackbox_append_after_another_mount_grows_file_uses_current_eof() {
    if !require_fuse() {
        return;
    }
    use std::io::Write;
    let addrs = addresses(2);
    let first = tempfile::tempdir().unwrap();
    let second = tempfile::tempdir().unwrap();
    std::fs::write(first.path().join("data"), b"").unwrap();
    let mut a = Node::start("a", first, addrs[0], &[("b".into(), addrs[1])]);
    let mut b = Node::start("b", second, addrs[1], &[("a".into(), addrs[0])]);
    let file = b.path().join("data");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if std::fs::metadata(&file).is_ok_and(|metadata| metadata.len() == 0) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "remote empty file must be visible"
        );
        std::thread::sleep(Duration::from_millis(25));
    }
    let mut writer = std::fs::OpenOptions::new()
        .write(true)
        .open(a.path().join("data"))
        .unwrap();
    writer.write_all(b"abcdef").unwrap();
    drop(writer);
    let mut appender = std::fs::OpenOptions::new()
        .append(true)
        .open(&file)
        .unwrap();
    appender.write_all(b"-new").unwrap();
    drop(appender);
    assert_eq!(
        std::fs::read(a.path().join("data")).unwrap(),
        b"abcdef-new",
        "append must use the current owner EOF"
    );
    b.stop();
    a.stop();
}

#[test]
fn blackbox_writable_mmap_and_append_update_owner() {
    if !require_fuse() || !posix_contract::require_direct_io_mmap_test_kernel() {
        return;
    }
    let addrs = addresses(2);
    let first = tempfile::tempdir().unwrap();
    let second = tempfile::tempdir().unwrap();
    std::fs::write(first.path().join("local"), b"abcdef").unwrap();
    std::fs::write(first.path().join("remote"), b"abcdef").unwrap();
    let mut a = Node::start("a", first, addrs[0], &[("b".into(), addrs[1])]);
    let mut b = Node::start("b", second, addrs[1], &[("a".into(), addrs[0])]);
    let remote = b.path().join("remote");
    let deadline = Instant::now() + Duration::from_secs(10);
    while std::fs::metadata(&remote).is_err() {
        assert!(Instant::now() < deadline, "owner file not visible");
        std::thread::sleep(Duration::from_millis(25));
    }
    posix_contract::mmap_write_then_append(&a.path().join("local"), true);
    posix_contract::mmap_write_then_append(&remote, false);
    b.stop();
    a.stop();
    for name in ["local", "remote"] {
        assert_eq!(std::fs::read(a.path().join(name)).unwrap(), b"ZYcdef!");
    }
}

fn concurrent_owner_append(node_count: usize) {
    use std::io::Write;
    use std::sync::Barrier;

    if !require_fuse() {
        return;
    }
    let addrs = addresses(node_count);
    let ids: Vec<_> = (0..node_count).map(|i| format!("node-{i}")).collect();
    let mut nodes: Vec<_> = (0..node_count)
        .map(|i| {
            let root = tempfile::tempdir().unwrap();
            if i == 0 {
                std::fs::write(root.path().join("data"), b"").unwrap();
            }
            let peers: Vec<_> = (0..node_count)
                .filter(|&peer| peer != i)
                .map(|peer| (ids[peer].clone(), addrs[peer]))
                .collect();
            Node::start(&ids[i], root, addrs[i], &peers)
        })
        .collect();
    // Two nodes: owner-local vs remote. Three nodes: two remote mounts.
    let files: Vec<_> = nodes[node_count - 2..]
        .iter()
        .map(|node| {
            let path = node.path().join("data");
            let deadline = Instant::now() + Duration::from_secs(10);
            while std::fs::metadata(&path).is_err() {
                assert!(Instant::now() < deadline, "owner file not visible");
                std::thread::sleep(Duration::from_millis(25));
            }
            std::fs::OpenOptions::new().append(true).open(path).unwrap()
        })
        .collect();
    let barrier = Barrier::new(2);
    let record = |writer: usize, round: usize| format!("{writer}:{round:029}\n");
    std::thread::scope(|scope| {
        for (writer, mut file) in files.into_iter().enumerate() {
            let barrier = &barrier;
            scope.spawn(move || {
                // Finish every barrier round even on error so we can report
                // a failed write instead of stranding the other writer.
                let mut results = Vec::new();
                for round in 0..64 {
                    let line = record(writer, round);
                    barrier.wait();
                    results.push((file.write(line.as_bytes()), line.len()));
                }
                for (result, len) in results {
                    assert_eq!(result.unwrap(), len, "short append");
                }
            });
        }
    });
    for node in nodes.iter_mut().rev() {
        node.stop();
    }
    let data = std::fs::read_to_string(nodes[0].path().join("data")).unwrap();
    let mut actual: Vec<_> = data.split_inclusive('\n').map(str::to_owned).collect();
    actual.sort();
    let expected: Vec<_> = (0..2)
        .flat_map(|writer| (0..64).map(move |round| record(writer, round)))
        .collect();
    assert_eq!(
        actual, expected,
        "each acknowledged record must occur exactly once"
    );
}

#[test]
fn blackbox_owner_and_peer_append_without_losing_records() {
    concurrent_owner_append(2);
}

#[test]
fn blackbox_two_peers_append_without_losing_records() {
    concurrent_owner_append(3);
}

#[test]
fn blackbox_remote_description_survives_owner_unlink_and_recreate() {
    use std::os::unix::fs::FileExt;
    if !require_fuse() {
        return;
    }
    let addrs = addresses(2);
    let first = tempfile::tempdir().unwrap();
    let second = tempfile::tempdir().unwrap();
    std::fs::write(first.path().join("data"), b"original").unwrap();
    let mut a = Node::start("a", first, addrs[0], &[("b".into(), addrs[1])]);
    let mut b = Node::start("b", second, addrs[1], &[("a".into(), addrs[0])]);
    let deadline = Instant::now() + Duration::from_secs(10);
    while std::fs::metadata(b.path().join("data")).is_err() {
        assert!(Instant::now() < deadline, "owner file not visible");
        std::thread::sleep(Duration::from_millis(25));
    }
    let fd = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(b.path().join("data"))
        .unwrap();
    std::fs::remove_file(a.path().join("data")).unwrap();
    std::fs::write(a.path().join("data"), b"replacement").unwrap();
    fd.set_len(4).unwrap();
    assert_eq!(fd.write_at(b"OLD!", 0).unwrap(), 4);
    fd.sync_all().unwrap();
    let mut bytes = [0; 4];
    fd.read_exact_at(&mut bytes, 0).unwrap();
    assert_eq!(&bytes, b"OLD!");
    drop(fd);
    b.stop();
    a.stop();
    assert_eq!(
        std::fs::read(a.path().join("data")).unwrap(),
        b"replacement"
    );
}

/// The whole product under one assertion: a folder is built from several
/// remote folders, a file seeded on one node's backing directory appears in
/// every other node's mount, and a file created through one node's mount is
/// visible in the others. A change in one folder is present in them all.
#[test]
fn blackbox_changes_on_one_node_are_visible_in_all_others() {
    if !require_fuse() {
        return;
    }
    let addrs = addresses(3);
    let ids: Vec<String> = (0..3).map(|i| format!("node-{i}")).collect();
    let roots: Vec<tempfile::TempDir> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    // Seed each node's own pre-existing file before its process starts.
    for i in 0..3 {
        std::fs::write(
            roots[i].path().join(format!("own-{i}.txt")),
            format!("from {i}"),
        )
        .unwrap();
    }
    let mut nodes = Vec::new();
    for (i, root) in roots.into_iter().enumerate() {
        let p = peers(i, 3, &ids, &addrs);
        nodes.push(Node::start(&ids[i], root, addrs[i], &p));
    }
    std::thread::sleep(Duration::from_millis(600));

    // Every node's mount lists every node's seeded file.
    for i in 0..3 {
        for j in 0..3 {
            let content = std::fs::read_to_string(nodes[i].path().join(format!("own-{j}.txt")));
            assert!(
                content.is_ok() && content.unwrap().trim() == format!("from {j}"),
                "node {i}'s mount must show node {j}'s file"
            );
        }
    }

    // Create a file through node 0's mount; it must appear in the others.
    std::fs::write(
        nodes[0].path().join("new-file.txt"),
        b"created-through-mount",
    )
    .unwrap();
    std::thread::sleep(Duration::from_millis(900));
    for i in 0..3 {
        let ok = std::fs::read(nodes[i].path().join("new-file.txt"))
            .ok()
            .as_deref()
            == Some(b"created-through-mount".as_ref());
        assert!(ok, "change on node 0 must be visible in node {i}'s mount");
    }

    for node in nodes.iter_mut() {
        node.stop();
    }
}

#[test]
fn blackbox_reused_peer_address_cannot_serve_the_old_owners_file() {
    use std::os::unix::fs::FileExt;
    if !require_fuse() {
        return;
    }
    let addrs = addresses(2);
    let owner_root = tempfile::tempdir().unwrap();
    std::fs::write(owner_root.path().join("owner-file"), b"original").unwrap();
    let mut owner = Node::start("owner", owner_root, addrs[1], &[]);
    let observer = Node::start(
        "observer",
        tempfile::tempdir().unwrap(),
        addrs[0],
        &[("owner".into(), addrs[1])],
    );
    let path = observer.path().join("owner-file");
    assert_eq!(std::fs::read(&path).unwrap(), b"original");
    let handle = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
    owner.stop();

    let replacement_root = tempfile::tempdir().unwrap();
    std::fs::write(replacement_root.path().join("owner-file"), b"replacement").unwrap();
    let replacement = Node::start("different-owner", replacement_root, addrs[1], &[]);
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        assert!(
            std::fs::read(&path).is_err(),
            "served the wrong owner's file"
        );
        assert!(
            handle.write_at(b"wrong", 0).is_err(),
            "wrote to the wrong owner"
        );
        // The background dialer must reach the replacement, but it must never
        // open the metadata gate: the stable identity doesn't match.
        let log = std::fs::read_to_string(replacement._logs.path().join("node.jsonl"))
            .unwrap_or_default();
        assert!(
            !log.contains("\"operation\":\"route\""),
            "a foreground RPC reached the wrong owner"
        );
        if log.contains("inbound session failed") {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "request never reached the new listener"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(
        std::fs::read(replacement.path().join("owner-file")).unwrap(),
        b"replacement"
    );
}

/// Discovery enrolls new peers, deduplicates manual peers, and follows a moved owner.
#[test]
fn blackbox_avahi_enrollment_and_changed_address() {
    use redb::{ReadableDatabase, ReadableTable, TableDefinition};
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
    let prefix = uuid::Uuid::new_v4().to_string();
    let ids: Vec<_> = (0..3).map(|i| format!("{prefix}-{i}")).collect();
    let mut addrs = addresses(4);
    addrs[3].set_ip("127.0.0.2".parse().unwrap());
    let roots: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    for (i, root) in roots.iter().enumerate() {
        std::fs::write(root.path().join(format!("seed-{i}")), format!("data-{i}")).unwrap();
    }
    let mut roots = roots.into_iter();
    let mut nodes = vec![
        Node::start_configured(
            &ids[0],
            roots.next().unwrap(),
            addrs[0],
            &[(ids[1].clone(), addrs[1])],
            None,
            true,
        ),
        Node::start_configured(&ids[1], roots.next().unwrap(), addrs[1], &[], None, true),
        Node::start_configured(&ids[2], roots.next().unwrap(), addrs[2], &[], None, true),
    ];
    let deadline = Instant::now() + Duration::from_secs(25);
    loop {
        if nodes.iter().all(|node| {
            (0..3).all(|i| {
                std::fs::read(node.path().join(format!("seed-{i}")))
                    .ok()
                    .as_deref()
                    == Some(format!("data-{i}").as_bytes())
            })
        }) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "Avahi peers did not become readable"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
    nodes[2].stop();
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let log =
            std::fs::read_to_string(nodes[0]._logs.path().join("node.jsonl")).unwrap_or_default();
        if log
            .lines()
            .any(|line| line.contains("peer advertisement withdrawn") && line.contains(&ids[2]))
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "stale discovery route was not withdrawn"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
    assert!(std::fs::read(nodes[0].path().join("seed-2")).is_err());
    assert!(
        std::fs::read_dir(nodes[0].path())
            .unwrap()
            .any(|entry| entry.unwrap().file_name() == "seed-2")
    );
    std::fs::write(nodes[2].path().join("after-restart"), b"new owner file").unwrap();

    // Restart a survivor with its existing DB while the owner is offline.
    // Its short reporting window must not prevent a later discovery.
    nodes[0].stop();
    let config = nodes[0]._logs.path().join("discovery.toml");
    std::fs::write(
        &config,
        "discovery_interface = \"lo\"\ndiscovery_timeout_secs = 1\n",
    )
    .unwrap();
    let restart_log = nodes[0]._logs.path().join("restart-survivor.jsonl");
    let mut survivor = Command::new(env!("CARGO_BIN_EXE_punkfs"));
    survivor
        .arg("--config")
        .arg(config)
        .arg(nodes[0].path())
        .arg(&ids[0])
        .arg("--listen")
        .arg(addrs[0].to_string())
        .arg("--db-path")
        .arg(nodes[0]._logs.path().join("catalog.redb"))
        .arg(format!("{}={}", ids[1], url(addrs[1])))
        .env("PUNKFS_LOG_DESTINATION", "file")
        .env("PUNKFS_LOG_FILE", &restart_log)
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    nodes[0].child = survivor.spawn().unwrap();
    nodes[0].wait_ready();
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let log = std::fs::read_to_string(&restart_log).unwrap_or_default();
        if log
            .lines()
            .any(|line| line.contains("known peer not found yet") && line.contains(&ids[2]))
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "offline DB peer was not reported"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_punkfs"));
    cmd.arg("--config")
        .arg(nodes[2]._logs.path().join("discovery.toml"))
        .arg(nodes[2].path())
        .arg(&ids[2])
        .arg("--listen")
        .arg(addrs[3].to_string())
        .arg("--db-path")
        .arg(nodes[2]._logs.path().join("catalog.redb"))
        .env("PUNKFS_LOG_DESTINATION", "file")
        .env(
            "PUNKFS_LOG_FILE",
            nodes[2]._logs.path().join("restart.jsonl"),
        )
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    nodes[2].child = cmd.spawn().unwrap();
    nodes[2].wait_ready();
    let deadline = Instant::now() + Duration::from_secs(25);
    loop {
        if nodes[..2].iter().all(|node| {
            std::fs::read(node.path().join("seed-2")).ok().as_deref() == Some(b"data-2")
                && std::fs::read(node.path().join("after-restart"))
                    .ok()
                    .as_deref()
                    == Some(b"new owner file")
        }) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "owner did not rejoin at its new address"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
    let log = std::fs::read_to_string(&restart_log).unwrap();
    assert!(
        log.lines()
            .any(|line| line.contains("peer found") && line.contains(&ids[2])),
        "late find was not logged"
    );
    for node in &mut nodes {
        node.stop();
    }
    let db = redb::Database::open(nodes[0]._logs.path().join("catalog.redb")).unwrap();
    let read = db.begin_read().unwrap();
    let peers = read
        .open_table(TableDefinition::<&str, u8>::new("peer_ids"))
        .unwrap();
    for id in &ids[1..] {
        assert!(peers.get(id.as_str()).unwrap().is_some());
    }
    assert_eq!(
        peers.iter().unwrap().count(),
        2,
        "peer table should contain IDs only"
    );
}

/// Three static peers keep an offline owner's files and recover when it returns.
#[test]
fn blackbox_three_nodes_owner_offline_and_rejoins() {
    use std::os::unix::fs::FileExt;

    if !require_fuse() {
        return;
    }
    let addrs = addresses(3);
    let ids = ["a".to_string(), "b".to_string(), "c".to_string()];
    let roots: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    for (i, root) in roots.iter().enumerate() {
        std::fs::write(root.path().join(format!("file-{i}")), b"original").unwrap();
    }
    let survivor_backing = std::fs::File::open(roots[1].path()).unwrap();
    let mut nodes: Vec<_> = roots
        .into_iter()
        .enumerate()
        .map(|(i, root)| Node::start(&ids[i], root, addrs[i], &peers(i, 3, &ids, &addrs)))
        .collect();

    let mut handles = Vec::new();
    for node in &nodes[1..] {
        let path = node.path().join("file-0");
        let deadline = Instant::now() + Duration::from_secs(10);
        while std::fs::read(&path).ok().as_deref() != Some(b"original") {
            assert!(
                Instant::now() < deadline,
                "owner file never became readable"
            );
            std::thread::sleep(Duration::from_millis(50));
        }
        handles.push(std::fs::OpenOptions::new().write(true).open(path).unwrap());
    }

    nodes[0].stop();
    for (i, node) in nodes.iter().enumerate().skip(1) {
        let names: Vec<_> = std::fs::read_dir(node.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert!(
            names.iter().any(|name| name == "file-0"),
            "offline name disappeared"
        );
        assert!(std::fs::read(node.path().join("file-0")).is_err());
        assert!(handles[i - 1].write_at(b"wrong", 0).is_err());
        let own = node.path().join(format!("file-{i}"));
        assert_eq!(std::fs::read(&own).unwrap(), b"original");
        let file = std::fs::OpenOptions::new().write(true).open(&own).unwrap();
        file.write_at(b"survivor", 0).unwrap();
        assert_eq!(std::fs::read(own).unwrap(), b"survivor");
    }
    drop(handles);

    // An unanswered create check refuses a mounted create. Out-of-band backing
    // changes can still conflict; keep exercising rejoin reconciliation below.
    assert_eq!(
        std::fs::File::create_new(nodes[1].path().join("collision.txt"))
            .unwrap_err()
            .raw_os_error(),
        Some(libc::ETIMEDOUT)
    );
    std::fs::write(nodes[0].path().join("collision.txt"), b"offline owner").unwrap();
    use std::os::fd::AsRawFd;
    std::fs::write(
        format!(
            "/proc/self/fd/{}/collision.txt",
            survivor_backing.as_raw_fd()
        ),
        b"incumbent",
    )
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while std::fs::read(nodes[2].path().join("collision.txt"))
        .ok()
        .as_deref()
        != Some(b"incumbent")
    {
        assert!(
            Instant::now() < deadline,
            "survivor's file never became visible"
        );
        std::thread::sleep(Duration::from_millis(50));
    }

    let mut cmd = Command::new(env!("CARGO_BIN_EXE_punkfs"));
    cmd.arg(nodes[0].path())
        .arg(&ids[0])
        .arg("--listen")
        .arg(addrs[0].to_string())
        .arg("--db-path")
        .arg(nodes[0]._logs.path().join("catalog.redb"))
        .env("PUNKFS_LOG_DESTINATION", "file")
        .env(
            "PUNKFS_LOG_FILE",
            nodes[0]._logs.path().join("restart.jsonl"),
        )
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    for (id, addr) in peers(0, 3, &ids, &addrs) {
        cmd.arg(format!("{id}={}", url(addr)));
    }
    nodes[0].child = cmd.spawn().expect("restart owner");
    nodes[0].wait_ready();
    for node in &nodes[1..] {
        let path = node.path().join("file-0");
        let deadline = Instant::now() + Duration::from_secs(10);
        while std::fs::read(&path).ok().as_deref() != Some(b"original") {
            assert!(Instant::now() < deadline, "owner file did not recover");
            std::thread::sleep(Duration::from_millis(50));
        }
    }
    // The existing survivor file keeps its name; the joining owner's file
    // must be renamed on its backing to the first free suffix.
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let reconciled = nodes.iter().all(|node| {
            std::fs::read(node.path().join("collision.txt"))
                .ok()
                .as_deref()
                == Some(b"incumbent")
                && std::fs::read(node.path().join("collision_2.txt"))
                    .ok()
                    .as_deref()
                    == Some(b"offline owner")
        });
        if reconciled {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "rejoining owner collision was not reconciled to collision.txt and collision_2.txt"
        );
        std::thread::sleep(Duration::from_millis(50));
    }

    for node in &mut nodes {
        node.stop();
    }
    assert_eq!(
        std::fs::read(nodes[0].path().join("collision_2.txt")).unwrap(),
        b"offline owner"
    );
    assert_eq!(
        std::fs::read(nodes[1].path().join("collision.txt")).unwrap(),
        b"incumbent"
    );
    assert_eq!(
        std::fs::read(nodes[0].path().join("file-0")).unwrap(),
        b"original"
    );
    for (i, node) in nodes.iter().enumerate().skip(1) {
        assert_eq!(
            std::fs::read(node.path().join(format!("file-{i}"))).unwrap(),
            b"survivor"
        );
        assert!(
            !node.path().join("file-0").exists(),
            "offline write was rerouted"
        );
    }
}

/// The merged folder behaves like a normal folder for reading a remote
/// file: the bytes a peer holds resolve through the other node's mount.
#[test]
fn blackbox_merged_folder_serves_remote_reads() {
    if !require_fuse() {
        return;
    }
    let addrs = addresses(2);
    let roots: Vec<tempfile::TempDir> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
    std::fs::write(roots[0].path().join("data.txt"), b"0123456789").unwrap();
    let ids = ["a".to_string(), "b".to_string()];
    let mut nodes = Vec::new();
    for (i, root) in roots.into_iter().enumerate() {
        let p = peers(i, 2, &ids, &addrs);
        nodes.push(Node::start(&ids[i], root, addrs[i], &p));
    }
    std::thread::sleep(Duration::from_millis(600));

    let remote = nodes[1].path().join("data.txt");
    assert_eq!(
        std::fs::read(&remote).ok(),
        Some(b"0123456789".to_vec()),
        "node 1 must read node 0's remote file unchanged"
    );

    for node in nodes.iter_mut() {
        node.stop();
    }
}

/// **Known gap — expected to fail today.** The merged folder must act like a
/// normal folder for the mutation operations a shell reaches for daily:
/// truncating an existing file (`echo > file` / `truncate -s`) and changing
/// its mode (`chmod`). Today the underlying `setattr` is refused with
/// `ENOSYS` (see `tests/CONFORMANCE.md`), so this test fails — it is the
/// specification we are building toward, exercised on the real running node
/// processes, not a mock.
#[test]
fn blackbox_mutations_on_remote_existing_files() {
    if !require_fuse() {
        return;
    }
    let addrs = addresses(2);
    let roots: Vec<tempfile::TempDir> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
    std::fs::write(roots[0].path().join("data.txt"), b"0123456789").unwrap();
    let ids = ["a".to_string(), "b".to_string()];
    let mut nodes = Vec::new();
    for (i, root) in roots.into_iter().enumerate() {
        let p = peers(i, 2, &ids, &addrs);
        nodes.push(Node::start(&ids[i], root, addrs[i], &p));
    }
    std::thread::sleep(Duration::from_millis(600));

    // Truncate a remote existing file through node 1's mount.
    // `echo > file` opens with O_TRUNC; that must empty the owning file.
    let remote = nodes[1].path().join("data.txt");
    std::fs::OpenOptions::new()
        .write(true)
        .truncate(true)
        .open(&remote)
        .unwrap_or_else(|err| {
            panic!("CONTRACT: truncating an existing remote file must succeed, got {err:?} (setattr refused with ENOSYS today)")
        });

    // The owning node's file must now be empty. Node 0 covers its own backing
    // as its mount, so reading node 0's mount path reads node 0's backing.
    let backing_now = std::fs::read_to_string(nodes[0].path().join("data.txt"));
    let empty = backing_now.as_ref().map(|s| s.is_empty()).unwrap_or(false);
    assert!(
        empty,
        "after truncate the owning file must be empty, got {backing_now:?}"
    );

    // chmod a remote existing file through node 1's mount.
    use std::os::unix::fs::PermissionsExt;
    let remote_meta = std::fs::metadata(&remote).expect("remote file readable");
    let before = remote_meta.permissions().mode();
    std::fs::set_permissions(&remote, std::fs::Permissions::from_mode(0o600)).unwrap_or_else(|err| {
        panic!("CONTRACT: chmod on a remote existing file must succeed, got {err:?} (setattr refused today)")
    });
    let after = std::fs::metadata(&remote).unwrap().permissions().mode();
    assert_eq!(
        after & 0o777,
        0o600,
        "CONTRACT: chmod must change the mode (was 0o{before:o})"
    );

    for node in nodes.iter_mut() {
        node.stop();
    }
}

#[test]
fn blackbox_startup_scans_more_than_one_peer_inventory_batch() {
    if !require_fuse() {
        return;
    }
    let addr = addresses(1)[0];
    let root = tempfile::tempdir().unwrap();
    for i in 0..4097 {
        std::fs::File::create(root.path().join(format!("file-{i}"))).unwrap();
    }
    // Do not enumerate the FUSE mount here: that exercises a separate, much
    // more expensive directory-refresh path. Wait for the actual startup-scan
    // event, then check its durable result after stopping the process.
    let logs = tempfile::tempdir().unwrap();
    let db_path = logs.path().join("catalog.redb");
    let log_path = logs.path().join("node.jsonl");
    let child = Command::new(env!("CARGO_BIN_EXE_punkfs"))
        .arg(root.path())
        .arg("large")
        .arg("--listen")
        .arg(addr.to_string())
        .arg("--db-path")
        .arg(&db_path)
        .env("PUNKFS_LOG_DESTINATION", "file")
        .env("PUNKFS_LOG_FILE", &log_path)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut node = Node {
        child,
        root,
        _logs: logs,
    };
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        assert!(
            node.child.try_wait().unwrap().is_none(),
            "node exited during startup"
        );
        let log = std::fs::read_to_string(&log_path).unwrap_or_default();
        if log.contains("startup local scan completed") && log.contains("node started") {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "large startup scan did not complete"
        );
        std::thread::sleep(Duration::from_millis(25));
    }
    node.stop();
    let db = punkfs::db::persistent::PersistentDb::open(&db_path).unwrap();
    assert!(db.get_inode("/file-4096").unwrap().is_some());
}

#[test]
fn blackbox_minimal_cache_allows_creating_local_file() {
    if !require_fuse() {
        return;
    }
    let addr = addresses(1)[0];
    let root = tempfile::tempdir().unwrap();
    let node = Node::start_with_cache("one", root, addr, &[], Some((25, 1)));
    let path = node.path().join("created");
    std::fs::write(&path, b"hello").unwrap();
    std::thread::sleep(Duration::from_millis(50));
    assert_eq!(std::fs::read(&path).unwrap(), b"hello");
}

#[test]
fn blackbox_tiny_cache_listing_keeps_new_names_and_hides_deleted_names() {
    if !require_fuse() {
        return;
    }
    use std::os::unix::fs::MetadataExt;
    let root = tempfile::tempdir().unwrap();
    std::fs::write(root.path().join("cold"), b"cold data").unwrap();
    std::fs::write(root.path().join("gone"), b"old data").unwrap();
    let node = Node::start_with_cache("a", root, addresses(1)[0], &[], Some((1, 1)));
    let gone = node.path().join("gone");
    let new = node.path().join("new");
    let old_inode = std::fs::metadata(&gone).unwrap().ino();
    std::fs::remove_file(&gone).unwrap();
    std::fs::write(&new, b"new data").unwrap();
    let names = std::fs::read_dir(node.path())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(names, ["cold", "new"]);
    assert_eq!(
        std::fs::metadata(&gone).unwrap_err().raw_os_error(),
        Some(libc::ENOENT)
    );
    std::fs::write(&gone, b"recreated").unwrap();
    assert_ne!(std::fs::metadata(&gone).unwrap().ino(), old_inode);
}

#[test]
fn blackbox_peer_rename_after_cache_eviction_preserves_inode_and_removes_old_name() {
    if !require_fuse() {
        return;
    }
    use std::os::unix::fs::MetadataExt;
    let addrs = addresses(2);
    let root_a = tempfile::tempdir().unwrap();
    let root_b = tempfile::tempdir().unwrap();
    std::fs::write(root_a.path().join("before"), b"payload").unwrap();
    let a = Node::start("a", root_a, addrs[0], &[("b".into(), addrs[1])]);
    let b = Node::start_with_cache(
        "b",
        root_b,
        addrs[1],
        &[("a".into(), addrs[0])],
        Some((25, 1)),
    );
    let old = b.path().join("before");
    let ino = std::fs::metadata(&old).unwrap().ino();
    std::thread::sleep(Duration::from_millis(60));
    std::fs::rename(a.path().join("before"), a.path().join("after")).unwrap();
    let new = b.path().join("after");
    assert_eq!(std::fs::metadata(&new).unwrap().ino(), ino);
    assert_eq!(std::fs::read(&new).unwrap(), b"payload");
    assert!(!old.exists());
    let names: Vec<_> = std::fs::read_dir(b.path())
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    assert_eq!(names, vec![std::ffi::OsString::from("after")]);
}

#[test]
fn blackbox_toml_config_and_redb_persist_inodes_across_restart() {
    if !require_fuse() {
        return;
    }
    use std::os::unix::fs::MetadataExt;
    let addrs = addresses(2);
    let dir_a = tempfile::tempdir().unwrap();
    let dir_b = tempfile::tempdir().unwrap();
    std::fs::write(dir_a.path().join("seed.txt"), b"seeded-before-start").unwrap();

    let cfg_dir = tempfile::tempdir().unwrap();
    let db_a = cfg_dir.path().join("a.redb");
    let db_b = cfg_dir.path().join("b.redb");
    let toml_a = cfg_dir.path().join("a.toml");
    let toml_b = cfg_dir.path().join("b.toml");

    std::fs::write(
        &toml_a,
        format!(
            "mountpoint = \"{}\"\nnode_id = \"a\"\nlisten = \"{}\"\ndb_path = \"{}\"\ncache_ttl_ms = 500\ncache_max_entries = 64\n\n[peers]\nb = \"{}\"\n",
            dir_a.path().display(),
            addrs[0],
            db_a.display(),
            url(addrs[1])
        ),
    )
    .unwrap();
    std::fs::write(
        &toml_b,
        format!(
            "mountpoint = \"{}\"\nnode_id = \"b\"\nlisten = \"{}\"\ndb_path = \"{}\"\ncache_ttl_ms = 500\ncache_max_entries = 64\n\n[peers]\na = \"{}\"\n",
            dir_b.path().display(),
            addrs[1],
            db_b.display(),
            url(addrs[0])
        ),
    )
    .unwrap();

    let spawn_from_toml = |cfg: &Path, mount: &Path| -> Child {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_punkfs"));
        cmd.arg("--config")
            .arg(cfg)
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        let mut child = cmd.spawn().expect("spawn punkfs from toml");
        let target = std::fs::canonicalize(mount).unwrap();
        let deadline = Instant::now() + Duration::from_secs(15);
        while Instant::now() < deadline {
            assert!(
                child.try_wait().unwrap().is_none(),
                "node exited during startup"
            );
            let mounted = std::fs::read_to_string("/proc/self/mounts")
                .unwrap_or_default()
                .lines()
                .any(|line| {
                    let mut fields = line.split_whitespace();
                    fields.nth(1).is_some_and(|p| p == target.to_string_lossy())
                        && fields.next().is_some_and(|kind| kind.starts_with("fuse"))
                });
            if mounted {
                return child;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        panic!("node never mounted at {}", target.display());
    };

    let mut child_a = spawn_from_toml(&toml_a, dir_a.path());
    let mut child_b = spawn_from_toml(&toml_b, dir_b.path());

    // Browsing node b fetches node a's directory entries over gRPC.
    let deadline = Instant::now() + Duration::from_secs(10);
    while std::fs::metadata(dir_b.path().join("seed.txt")).is_err() {
        assert!(Instant::now() < deadline, "seed.txt not visible on peer b");
        std::thread::sleep(Duration::from_millis(30));
    }
    let ino_before = std::fs::metadata(dir_b.path().join("seed.txt"))
        .unwrap()
        .ino();
    assert!(db_a.exists());
    assert!(db_b.exists());

    // Stop node b and restart it with the same config/db_path: its local FUSE inode
    // for seed.txt must remain constant from redb.
    let _ = Command::new("kill")
        .args(["-TERM", &child_b.id().to_string()])
        .status();
    let _ = child_b.wait();
    // Stop the owner as well: the observer cannot rediscover the entry by RPC,
    // so an inode match here proves the persisted catalog supplied it.
    let _ = Command::new("kill")
        .args(["-TERM", &child_a.id().to_string()])
        .status();
    let _ = child_a.wait();

    let mut child_b2 = spawn_from_toml(&toml_b, dir_b.path());
    let ino_after = std::fs::metadata(dir_b.path().join("seed.txt"))
        .unwrap()
        .ino();
    assert_eq!(ino_before, ino_after, "constant local inode across restart");

    for (child, dir) in [(&mut child_b2, dir_b.path())] {
        let _ = Command::new("kill")
            .args(["-TERM", &child.id().to_string()])
            .status();
        let _ = child.wait();
        let _ = Command::new("fusermount3")
            .args(["-u", "-z"])
            .arg(dir)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
}

/// The endgame cross-write path: create a file through node 0's mount,
/// rewrite/append it through node 1's mount, then read the result through
/// node 2's mount. A change written on one mount must be present and
/// viewable on another.
///
/// This is the strictest "one folder from several remote folders" claim: the
/// mutation happens on a *different* mount than the one that created the
/// file, and a *third* mount observes it. It may fail today where the
/// write-through-routing or metadata refresh is incomplete — that is the
/// specification we build toward.
#[test]
fn blackbox_cross_mount_write_is_visible_on_a_third_mount() {
    if !require_fuse() {
        return;
    }
    let addrs = addresses(3);
    let ids: Vec<String> = (0..3).map(|i| format!("node-{i}")).collect();
    let roots: Vec<tempfile::TempDir> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let mut nodes = Vec::new();
    for (i, root) in roots.into_iter().enumerate() {
        let p = peers(i, 3, &ids, &addrs);
        nodes.push(Node::start(&ids[i], root, addrs[i], &p));
    }
    std::thread::sleep(Duration::from_millis(600));

    // 1) Create a file through node 0's mount.
    std::fs::write(nodes[0].path().join("cross.txt"), b"version-1").unwrap();

    // 2) Append to it through node 1's mount (node 1 does not own the file).
    //    Append avoids O_TRUNC so the write is not blocked by the setattr gap;
    //    this isolates the cross-mount *routing* being tested here.
    {
        use std::io::Write;
        std::fs::OpenOptions::new()
            .append(true)
            .open(nodes[1].path().join("cross.txt"))
            .expect("node 1 must open node 0's file for writing")
            .write_all(b"-v2")
            .expect("append through node 1's mount");
    }

    // 3) Read it through node 2's mount — the change written on mount 1 must
    //    be present and viewable on a third mount. Poll briefly, because
    //    under parallel load the change may need a listing refresh to arrive
    //    on node 2's view.
    let deadline = Instant::now() + Duration::from_secs(10);
    let content = loop {
        let c = std::fs::read(nodes[2].path().join("cross.txt"))
            .expect("node 2 must see the file created on node 0");
        if c == b"version-1-v2" || Instant::now() >= deadline {
            break c;
        }
        std::thread::sleep(Duration::from_millis(150));
    };
    assert_eq!(
        content, b"version-1-v2",
        "the append made through node 1's mount must be visible on node 2's mount"
    );

    for node in nodes.iter_mut() {
        node.stop();
    }
}
