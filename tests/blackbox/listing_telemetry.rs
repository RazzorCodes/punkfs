use super::{Node, addresses, require_fuse};
use std::{
    collections::HashSet,
    fs,
    time::{Duration, Instant},
};

pub(super) fn events(node: &Node) -> Vec<serde_json::Value> {
    fs::read_to_string(node._logs.path().join("node.jsonl"))
        .unwrap_or_default()
        .lines()
        .filter_map(|line| serde_json::from_str(line).ok())
        .collect()
}

#[test]
fn listing_cache_peer_and_xattr_events_share_fuse_correlation() {
    if !require_fuse() {
        return;
    }
    let addr = addresses(2);
    let root = tempfile::tempdir().unwrap();
    fs::create_dir(root.path().join("folder")).unwrap();
    fs::write(root.path().join("folder/file"), b"private-content").unwrap();
    let owner = Node::start("owner", root, addr[0], &[]);
    let reader = Node::start_with_cache(
        "reader",
        tempfile::tempdir().unwrap(),
        addr[1],
        &[("owner".into(), addr[0])],
        Some((5000, 128)),
    );
    let dir = reader.path().join("folder");
    let deadline = Instant::now() + Duration::from_secs(8);
    while !dir.is_dir() {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(fs::read_dir(&dir).unwrap().count(), 1);
    assert_eq!(fs::metadata(dir.join("file")).unwrap().len(), 15);
    assert_eq!(fs::metadata(dir.join("file")).unwrap().len(), 15);
    use std::os::unix::ffi::OsStrExt;
    let path = std::ffi::CString::new(dir.join("file").as_os_str().as_bytes()).unwrap();
    assert!(unsafe { libc::llistxattr(path.as_ptr(), std::ptr::null_mut(), 0) } >= 0);
    let deadline = Instant::now() + Duration::from_secs(3);
    let logs = loop {
        let logs = events(&reader);
        if logs.iter().any(|event| {
            event["component"] == "operation.completed"
                && event["operation"] == "listxattr"
                && event["fields"]["stage"] == "fuse"
        }) {
            break logs;
        }
        assert!(Instant::now() < deadline, "telemetry was not flushed");
        std::thread::sleep(Duration::from_millis(20));
    };
    let summary = logs
        .iter()
        .find(|event| {
            event["component"] == "store.listing"
                && event["operation"] == "refresh"
                && event["fields"]["path"] == "/folder"
        })
        .expect("missing listing summary");
    assert_eq!(summary["fields"]["answered"], 1);
    assert_eq!(summary["fields"]["entries"], 1);
    assert_eq!(summary["fields"]["complete"], true);
    assert!(summary["fields"]["peer_wait_us"].is_number());
    assert!(summary["fields"]["reconciliation_us"].is_number());
    let summary_id = summary["correlation_id"].as_str().unwrap();
    assert!(logs.iter().any(|e| e["component"] == "operation.completed"
        && e["operation"] == "list_directory"
        && e["fields"]["stage"] == "rpc_client"
        && e["fields"]["bytes"].as_u64().is_some_and(|size| size > 0)
        && e["correlation_id"] == summary_id));
    assert!(logs.iter().any(|e| e["component"] == "operation.completed"
        && e["fields"]["stage"] == "fuse"
        && e["correlation_id"] == summary_id));
    let fuse_ids: HashSet<&str> = logs
        .iter()
        .filter(|e| e["component"] == "operation.completed" && e["fields"]["stage"] == "fuse")
        .filter_map(|e| e["correlation_id"].as_str())
        .collect();
    for op in ["listing_cache", "attribute_cache"] {
        assert!(
            logs.iter().any(|e| e["component"] == "metadata_cache"
                && e["operation"] == op
                && e["fields"]["decision"] == "hit"
                && e["correlation_id"]
                    .as_str()
                    .is_some_and(|id| fuse_ids.contains(id))),
            "missing correlated {op} hit"
        );
    }
    let xattr = logs
        .iter()
        .find(|e| {
            e["component"] == "operation.completed"
                && e["operation"] == "listxattr"
                && e["fields"]["stage"] == "fuse"
        })
        .unwrap();
    assert!(logs.iter().any(|e| e["component"] == "operation.completed"
        && e["operation"] == "list_xattr"
        && e["fields"]["stage"] == "rpc_client"
        && e["correlation_id"] == xattr["correlation_id"]));
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let owner_logs = events(&owner);
        if let (Some(listing), Some(xattr_server)) = (
            owner_logs.iter().find(|e| {
                e["component"] == "operation.completed"
                    && e["operation"] == "list_directory"
                    && e["fields"]["stage"] == "rpc_server"
                    && e["correlation_id"] == summary_id
            }),
            owner_logs.iter().find(|e| {
                e["component"] == "operation.completed"
                    && e["operation"] == "list_xattr"
                    && e["fields"]["stage"] == "rpc_server"
                    && e["correlation_id"] == xattr["correlation_id"]
            }),
        ) {
            assert_eq!(listing["fields"]["entry_count"], 1);
            assert_eq!(xattr_server["fields"]["xattr_count"], 0);
            assert_eq!(xattr_server["fields"]["bytes"], 0);
            break;
        }
        assert!(Instant::now() < deadline, "missing owner completion events");
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(
        !logs
            .iter()
            .any(|event| event.to_string().contains("private-content"))
    );
}

#[test]
fn offline_metadata_fallback_is_logged_with_correlation() {
    if !require_fuse() {
        return;
    }
    let addr = addresses(2);
    let root = tempfile::tempdir().unwrap();
    fs::write(root.path().join("file"), b"data").unwrap();
    let mut owner = Node::start("owner", root, addr[0], &[]);
    let reader = Node::start_with_cache(
        "reader",
        tempfile::tempdir().unwrap(),
        addr[1],
        &[("owner".into(), addr[0])],
        Some((100, 128)),
    );
    let file = reader.path().join("file");
    let deadline = Instant::now() + Duration::from_secs(8);
    while fs::metadata(&file).is_err() {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(20));
    }
    owner.stop();
    std::thread::sleep(Duration::from_millis(150));
    assert_eq!(fs::metadata(&file).unwrap().len(), 4);
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let logs = events(&reader);
        if let Some(fallback) = logs
            .iter()
            .find(|e| e["component"] == "filesystem.metadata" && e["operation"] == "fallback")
        {
            assert_eq!(fallback["severity"], "warning");
            assert!(logs.iter().any(|e| e["component"] == "operation.completed"
                && e["fields"]["stage"] == "fuse"
                && e["correlation_id"] == fallback["correlation_id"]));
            break;
        }
        assert!(
            Instant::now() < deadline,
            "missing attribute fallback event"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}
