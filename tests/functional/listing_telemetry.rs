use punkfs::telemetry::{self, Config, Destination, OperationContext, Severity};
use punkfs::{FsNode, Store, StoreApi};
use std::time::Duration;

#[test]
fn cache_decisions_are_correlated_and_respect_threshold() {
    if let Some(log) = std::env::var_os("PUNKFS_LISTING_TELEMETRY_TEST") {
        let level = if std::env::var("PUNKFS_LISTING_TELEMETRY_LEVEL").unwrap() == "debug" {
            Severity::Debug
        } else {
            Severity::Info
        };
        let mut guard = telemetry::init_global(Config {
            threshold: level,
            destination: Destination::File(log.clone().into()),
            queue_capacity: 1024,
            max_file_bytes: 1_000_000,
            retained_files: 1,
            service: "listing-test".into(),
        })
        .unwrap();
        let root = tempfile::tempdir().unwrap();
        let state = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("private-name"), b"content-not-for-logs").unwrap();
        let store = Store::new_local_with_cache(
            &[],
            FsNode {
                node_id: "local".into(),
            },
            root.path(),
            &state.path().join("catalog.redb"),
            Duration::from_secs(5),
            32,
        )
        .unwrap();
        let miss = OperationContext::new();
        let first = OperationContext::new();
        let hit = OperationContext::new();
        assert!(
            store
                .fresh_attr_in(&miss, "/private-name")
                .unwrap()
                .is_none()
        );
        store.ensure_listed_in(&first, "/").unwrap();
        store.ensure_listed_in(&hit, "/").unwrap();
        assert!(
            store
                .fresh_attr_in(&hit, "/private-name")
                .unwrap()
                .is_some()
        );
        assert!(guard.shutdown(Duration::from_secs(2)));
        let text = std::fs::read_to_string(log).unwrap();
        assert!(!text.contains("private-name"));
        assert!(!text.contains("content-not-for-logs"));
        let events: Vec<serde_json::Value> = text
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        let has = |op: &str, decision: &str, ctx: &OperationContext| {
            events.iter().any(|event| {
                event["component"] == "metadata_cache"
                    && event["operation"] == op
                    && event["fields"]["decision"] == decision
                    && event["correlation_id"] == ctx.id().to_string()
                    && event["severity"] == "debug"
            })
        };
        if level == Severity::Debug {
            assert!(has("attribute_cache", "miss", &miss));
            assert!(has("listing_cache", "miss", &first));
            assert!(has("listing_cache", "hit", &hit));
            assert!(has("attribute_cache", "hit", &hit));
        } else {
            assert!(
                !events
                    .iter()
                    .any(|event| event["operation"] == "listing_cache"
                        || event["operation"] == "attribute_cache")
            );
        }
        return;
    }
    for level in ["debug", "info"] {
        let logs = tempfile::tempdir().unwrap();
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "listing_telemetry::cache_decisions_are_correlated_and_respect_threshold",
                "--nocapture",
            ])
            .env(
                "PUNKFS_LISTING_TELEMETRY_TEST",
                logs.path().join("events.jsonl"),
            )
            .env("PUNKFS_LISTING_TELEMETRY_LEVEL", level)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{level} child failed: {} {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }
}
