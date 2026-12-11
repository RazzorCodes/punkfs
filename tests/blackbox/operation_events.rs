//! Real clients and real owner logs; no collector, mock clock or flush RPC.
use super::{Node, addresses, require_fuse};
use serde_json::Value;
use std::{
    fs,
    io::Write,
    time::{Duration, Instant},
};

fn completions(node: &Node) -> Vec<Value> {
    let log = fs::read_to_string(node._logs.path().join("node.jsonl")).unwrap();
    assert!(!log.contains("TEST-CONTENT-do-not-log"));
    // The last line can be in flight on the background writer.
    log.split_inclusive('\n')
        .filter(|line| line.ends_with('\n'))
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .filter(|e| e["component"] == "operation.completed")
        .collect()
}

#[test]
fn local_events_trace_remote_transfer_and_error_without_a_collector() {
    if !require_fuse() {
        return;
    }
    let addresses = addresses(2);
    let backing = tempfile::tempdir().unwrap();
    let contents = b"TEST-CONTENT-do-not-log";
    fs::write(backing.path().join("track"), contents).unwrap();
    let owner = Node::start(
        "nas",
        backing,
        addresses[0],
        &[("laptop".into(), addresses[1])],
    );
    let client = Node::start(
        "laptop",
        tempfile::tempdir().unwrap(),
        addresses[1],
        &[("nas".into(), addresses[0])],
    );
    let file = client.path().join("track");
    let deadline = Instant::now() + Duration::from_secs(10);
    while fs::metadata(&file).is_err() {
        assert!(Instant::now() < deadline, "remote file not visible");
        std::thread::sleep(Duration::from_millis(25));
    }
    assert_eq!(fs::read(&file).unwrap(), contents);
    let mut fd = fs::OpenOptions::new().write(true).open(&file).unwrap();
    // The fd still targets the old object after an owner-side rename. No
    // auditing code should look the name up again to identify this write.
    fs::rename(owner.path().join("track"), owner.path().join("moved")).unwrap();
    fd.write_all(b"abc").unwrap();
    drop(fd);
    assert_eq!(
        fs::metadata(client.path().join("not-here"))
            .unwrap_err()
            .raw_os_error(),
        Some(libc::ENOENT)
    );

    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let local = completions(&client);
        let remote = completions(&owner);
        let matched = |op: &str, n: usize| {
            local.iter().any(|fuse| {
                let f = &fuse["fields"];
                if fuse["operation"] != op
                    || f["stage"] != "fuse"
                    || f["bytes"] != n
                    || f["result"] != "ok"
                {
                    return false;
                }
                assert_eq!(f["path"], "/track");
                assert_eq!(f["owner_node"], "nas");
                assert!(f["guid"].as_str().is_some_and(|v| !v.is_empty()));
                let id = &fuse["correlation_id"];
                assert!(uuid::Uuid::parse_str(id.as_str().unwrap()).is_ok());
                let valid = |e: &&Value, stage: &str, node: &str| {
                    let f = &e["fields"];
                    e["correlation_id"] == *id
                        && f["stage"] == stage
                        && f["node"] == node
                        && f["actor_node"] == "laptop"
                        && f["uid"] == unsafe { libc::getuid() }
                        && f["gid"] == unsafe { libc::getgid() }
                        && f["result"] == "ok"
                        && f["bytes"] == n
                        && f["duration_us"].as_u64().is_some()
                };
                valid(&fuse, "fuse", "laptop")
                    && local
                        .iter()
                        .filter(|e| {
                            valid(e, "rpc_client", "laptop")
                                && e["fields"]["peer_node"] == "nas"
                                && e["fields"]["guid"] == f["guid"]
                                && e["fields"]["path"] == "/track"
                        })
                        .count()
                        == 1
                    && remote
                        .iter()
                        .filter(|e| {
                            valid(e, "rpc_server", "nas")
                                && e["fields"]["guid"] == f["guid"]
                                && e["fields"]["path"] == "/track"
                        })
                        .count()
                        == 1
            })
        };
        let missing = local.iter().any(|e| {
            e["fields"]["stage"] == "fuse"
                && e["fields"]["path"] == "/not-here"
                && e["fields"]["guid"].is_null()
                && e["fields"]["errno"] == libc::ENOENT
                && e["fields"]["result"] == "error"
        });
        if matched("read", contents.len()) && matched("write", 3) && missing {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "unmatched completions: client {local:#?}, owner {remote:#?}"
        );
        std::thread::sleep(Duration::from_millis(25));
    }
}

#[test]
fn fuse_completion_reports_read_and_lookup_error() {
    if !require_fuse() {
        return;
    }
    let root = tempfile::tempdir().unwrap();
    fs::write(root.path().join("input"), b"hello").unwrap();
    let node = Node::start("completion-test", root, addresses(1)[0], &[]);
    assert_eq!(fs::read(node.path().join("input")).unwrap(), b"hello");
    assert_eq!(
        fs::metadata(node.path().join("missing"))
            .unwrap_err()
            .raw_os_error(),
        Some(libc::ENOENT)
    );

    let log = node._logs.path().join("node.jsonl");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let events: Vec<serde_json::Value> = fs::read_to_string(&log)
            .unwrap_or_default()
            .lines()
            .filter_map(|line| serde_json::from_str(line).ok())
            .collect();
        let matches = |op: &str, result: &str| {
            events
                .iter()
                .filter(|event| {
                    event["component"] == "operation.completed"
                        && event["operation"] == op
                        && event["fields"]["stage"] == "fuse"
                        && event["fields"]["result"] == result
                })
                .collect::<Vec<_>>()
        };
        let reads = matches("read", "ok");
        let missing = matches("lookup", "error");
        if !reads.is_empty() && !missing.is_empty() {
            let read = reads
                .iter()
                .find(|event| event["fields"]["bytes"] == 5)
                .expect("actual completed read length");
            assert!(read["fields"]["duration_us"].is_u64());
            assert_eq!(read["fields"]["node"], "completion-test");
            assert_eq!(read["fields"]["actor_node"], "completion-test");
            assert_eq!(read["fields"]["uid"], unsafe { libc::geteuid() });
            assert_eq!(read["fields"]["gid"], unsafe { libc::getegid() });
            assert!(uuid::Uuid::parse_str(read["correlation_id"].as_str().unwrap()).is_ok());
            assert!(
                missing
                    .iter()
                    .any(|event| event["fields"]["errno"] == libc::ENOENT
                        && event["fields"].get("bytes").is_none())
            );
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "missing FUSE completions: {events:?}"
        );
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
}
