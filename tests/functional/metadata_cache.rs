//! Exercise the public cache and attributes shared across entry kinds.
use std::time::{Duration, UNIX_EPOCH};

use punkfs::core::cache::metadata::{ListingOutcome, MetadataCache};
use punkfs::core::types::misc::{Access, FileAttrData, FileTimes, FsEntryKind, Stat};
use punkfs::core::types::{Availability, FsEntry};
use punkfs::telemetry::{self, Config, Destination, OperationContext, Severity};

#[test]
fn cache_keeps_extracted_attributes_and_inode_across_listings_and_outages() {
    let attributes = FileAttrData {
        guid: "file-guid".into(),
        kind: FsEntryKind::File,
        times: FileTimes::from_secs(1, 2, 3, 4),
        access: Access {
            mode: 0o640,
            uid: 12,
            gid: 34,
        },
        stat: Stat {
            size: 42,
            ..Stat::default()
        },
    };
    let entry = FsEntry {
        inode: 0,
        path: "/file".into(),
        guid: attributes.guid.clone(),
        kind: attributes.kind,
        node_id: "node-a".into(),
        availability: Availability::Available,
        attr: attributes.clone(),
    };
    let mut cache = MetadataCache::new();
    cache.insert_root("/", "root", FsEntryKind::Directory);
    assert!(
        cache
            .reconcile_from(
                "/",
                vec![(
                    "node-a".into(),
                    ListingOutcome::Answered(vec![entry.clone()])
                )]
            )
            .is_empty()
    );
    let inode = cache.get_inode("/file").unwrap();
    let cached = cache.get_entry(inode).unwrap();
    assert_eq!(cached.attr, attributes);
    assert_eq!(
        cached.attr.times.accessed,
        UNIX_EPOCH + Duration::from_secs(1)
    );
    assert_eq!(cached.attr.stat.block_size, 512);

    cache.reconcile_from("/", vec![("node-a".into(), ListingOutcome::Unreachable)]);
    let offline = cache.get_entry(inode).unwrap();
    assert_eq!(offline.availability, Availability::Inaccessible);
    assert_eq!(offline.attr, attributes);

    cache.reconcile_from(
        "/",
        vec![("node-a".into(), ListingOutcome::Answered(vec![entry]))],
    );
    assert_eq!(cache.get_inode("/file"), Some(inode));
    assert_eq!(
        cache.get_entry(inode).unwrap().availability,
        Availability::Available
    );
    assert_eq!(cache.get_entry(inode).unwrap().attr, attributes);
}

#[test]
fn shared_attributes_are_preserved_for_directories() {
    let attr = FileAttrData {
        guid: "directory-guid".into(),
        kind: FsEntryKind::Directory,
        times: FileTimes::from_secs(11, 12, 13, 14),
        access: Access {
            mode: 0o750,
            uid: 100,
            gid: 200,
        },
        stat: Stat {
            size: 4096,
            nlink: 2,
            ..Stat::default()
        },
    };
    let entry = FsEntry {
        inode: 0,
        path: "/dir".into(),
        guid: attr.guid.clone(),
        kind: attr.kind,
        node_id: "node-a".into(),
        availability: Availability::Available,
        attr: attr.clone(),
    };
    let mut cache = MetadataCache::new();
    cache.insert_root("/", "root", FsEntryKind::Directory);
    cache.reconcile_from(
        "/",
        vec![("node-a".into(), ListingOutcome::Answered(vec![entry]))],
    );
    let cached = cache.get_entry_by_path("/dir").unwrap();
    assert_eq!(cached.kind, FsEntryKind::Directory);
    assert_eq!(cached.attr, attr);
}

fn event_test_entry(path: &str, guid: &str, node: &str) -> FsEntry {
    FsEntry {
        inode: 0,
        path: path.into(),
        guid: guid.into(),
        kind: FsEntryKind::File,
        node_id: node.into(),
        availability: Availability::Available,
        attr: FileAttrData {
            guid: guid.into(),
            kind: FsEntryKind::File,
            ..FileAttrData::default()
        },
    }
}

fn events(path: &std::path::Path) -> Vec<serde_json::Value> {
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn logger_config(path: &std::path::Path, threshold: Severity) -> Config {
    Config {
        threshold,
        destination: Destination::File(path.into()),
        queue_capacity: 128,
        max_file_bytes: 100_000,
        retained_files: 1,
        service: "cache-test".into(),
    }
}

#[test]
fn cache_events_describe_conflicts_outages_recovery_and_mutations_without_paths() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("events.jsonl");
    let (logger, mut guard) = telemetry::start(logger_config(&path, Severity::Trace)).unwrap();
    let mut cache = MetadataCache::with_logger(logger);
    cache.insert_root("/", "root", FsEntryKind::Directory);
    let secret_path = "/private-filename-must-not-be-logged";
    let entry = event_test_entry(secret_path, "private-guid-must-not-be-logged", "node-a");
    let conflict_ctx = OperationContext::new();
    let conflict = cache.reconcile_from_in(
        &conflict_ctx,
        "/",
        vec![
            (
                "node-a".into(),
                ListingOutcome::Answered(vec![entry.clone()]),
            ),
            (
                "node-b".into(),
                ListingOutcome::Answered(vec![event_test_entry(
                    secret_path,
                    "other-guid",
                    "node-b",
                )]),
            ),
        ],
    );
    assert_eq!(conflict, vec![secret_path]);
    let outage_ctx = OperationContext::new();
    cache.reconcile_from_in(
        &outage_ctx,
        "/",
        vec![("node-a".into(), ListingOutcome::Unreachable)],
    );
    assert_eq!(
        cache.get_entry_by_path(secret_path).unwrap().availability,
        Availability::Inaccessible
    );
    let recovery_ctx = OperationContext::new();
    cache.reconcile_from_in(
        &recovery_ctx,
        "/",
        vec![("node-a".into(), ListingOutcome::Answered(vec![entry]))],
    );
    assert!(cache.rename_entry_in(&recovery_ctx, secret_path, "/also-private"));
    assert!(
        cache
            .remove_entry_in(&recovery_ctx, "/also-private")
            .is_some()
    );
    assert!(guard.shutdown(Duration::from_secs(2)));
    let raw = std::fs::read_to_string(&path).unwrap();
    assert!(
        !raw.contains(secret_path)
            && !raw.contains("also-private")
            && !raw.contains("private-guid")
    );
    let records = events(&path);
    let has = |message: &str, severity: &str, ctx: &OperationContext| {
        records.iter().any(|event| {
            event["message"] == message
                && event["severity"] == severity
                && event["correlation_id"] == ctx.id().to_string()
                && event["component"] == "metadata_cache"
                && event["console"] == false
        })
    };
    assert!(
        records
            .iter()
            .any(|e| e["operation"] == "initialize" && e["correlation_id"].is_null())
    );
    assert!(has(
        "conflicting names detected across nodes",
        "warning",
        &conflict_ctx
    ));
    assert!(has(
        "backing node did not answer; cached entries retained",
        "warning",
        &outage_ctx
    ));
    assert!(has(
        "no backing node answered the listing",
        "error",
        &outage_ctx
    ));
    assert!(has(
        "cached entries became available again",
        "info",
        &recovery_ctx
    ));
    assert!(has(
        "metadata cache rename completed",
        "debug",
        &recovery_ctx
    ));
    assert!(has(
        "metadata cache removal completed",
        "debug",
        &recovery_ctx
    ));
    assert!(records.iter().any(|e| e["operation"] == "reconcile"
        && e["correlation_id"] == recovery_ctx.id().to_string()
        && e["fields"]["entries_recovered"] == 1));
}

#[cfg(target_os = "linux")]
#[test]
fn cache_outcomes_do_not_depend_on_a_failing_log_sink() {
    let (logger, mut guard) = telemetry::start(logger_config(
        std::path::Path::new("/dev/full"),
        Severity::Info,
    ))
    .unwrap();
    let mut cache = MetadataCache::with_logger(logger.clone());
    let ctx = OperationContext::new();
    cache.upsert_entry_in(&ctx, event_test_entry("/file", "guid", "node-a"));
    assert!(
        cache
            .reconcile_from_in(
                &ctx,
                "/",
                vec![("node-a".into(), ListingOutcome::Unreachable)]
            )
            .is_empty()
    );
    assert_eq!(
        cache.get_entry_by_path("/file").unwrap().availability,
        Availability::Inaccessible
    );
    assert!(logger.flush(Duration::from_secs(2)));
    assert!(logger.stats().sink_failures > 0);
    let _ = guard.shutdown(Duration::from_secs(2));
}

#[test]
fn cache_ttl_and_max_size_evict_memory_but_keep_redb_inodes() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("cache.redb");
    let db = std::sync::Arc::new(punkfs::db::persistent::PersistentDb::open(&db_path).unwrap());
    let mut cache = MetadataCache::new();
    cache
        .attach_db(db, Some(Duration::from_millis(40)), Some(2))
        .unwrap();
    cache.insert_root("/", "/", FsEntryKind::Directory);
    for (path, guid) in [("/one", "g1"), ("/two", "g2"), ("/three", "g3")] {
        cache.upsert_entry(FsEntry {
            inode: 0,
            path: path.into(),
            guid: guid.into(),
            kind: FsEntryKind::File,
            node_id: "node-a".into(),
            availability: Availability::Available,
            attr: FileAttrData {
                guid: guid.into(),
                kind: FsEntryKind::File,
                ..Default::default()
            },
        });
    }
    assert!(cache.entries.len() <= 2);
    let ino_one = cache.lookup_inode("/one").unwrap();

    std::thread::sleep(Duration::from_millis(60));
    cache.prune_expired();
    assert!(
        cache.entries.iter().all(|e| e.path == "/"),
        "expired entries should be evicted from memory"
    );
    assert_eq!(cache.lookup_inode("/one"), Some(ino_one));
    assert_eq!(cache.lookup_path(ino_one).as_deref(), Some("/one"));

    // Rename preserves the constant inode; remove retires it and allocates a new one on recreate.
    assert!(cache.rename_entry("/one", "/one-renamed"));
    assert_eq!(cache.lookup_inode("/one-renamed"), Some(ino_one));
    cache.remove_entry("/one-renamed");
    cache.upsert_entry(FsEntry {
        inode: 0,
        path: "/one-renamed".into(),
        guid: "g1-new".into(),
        kind: FsEntryKind::File,
        node_id: "node-a".into(),
        availability: Availability::Available,
        attr: FileAttrData {
            guid: "g1-new".into(),
            kind: FsEntryKind::File,
            ..Default::default()
        },
    });
    assert_ne!(cache.lookup_inode("/one-renamed"), Some(ino_one));
}

#[test]
fn pruning_tracks_staggered_expirations_including_entries_before_attach() {
    let dir = tempfile::tempdir().unwrap();
    let db = std::sync::Arc::new(
        punkfs::db::persistent::PersistentDb::open(&dir.path().join("cache.redb")).unwrap(),
    );
    let mut cache = MetadataCache::new();
    cache.upsert_entry(event_test_entry("/older", "g1", "node-a"));
    std::thread::sleep(Duration::from_millis(200));
    cache
        .attach_db(db, Some(Duration::from_millis(500)), None)
        .unwrap();
    cache.upsert_entry(event_test_entry("/newer", "g2", "node-a"));
    std::thread::sleep(Duration::from_millis(350));
    cache.prune_expired();
    assert!(!cache.entries.iter().any(|entry| entry.path == "/older"));
    assert!(cache.entries.iter().any(|entry| entry.path == "/newer"));
    std::thread::sleep(Duration::from_millis(200));
    cache.prune_expired();
    assert!(!cache.entries.iter().any(|entry| entry.path == "/newer"));
}

#[test]
fn persisted_listing_reconciles_after_eviction_without_deleting_other_owner() {
    let dir = tempfile::tempdir().unwrap();
    let db = std::sync::Arc::new(
        punkfs::db::persistent::PersistentDb::open(&dir.path().join("cache.redb")).unwrap(),
    );
    let mut cache = MetadataCache::new();
    cache
        .attach_db(db, Some(Duration::from_millis(1)), Some(1))
        .unwrap();
    cache.insert_root("/", "/", FsEntryKind::Directory);
    let old = event_test_entry("/old", "stable-guid", "node-a");
    let other = event_test_entry("/other", "other-guid", "node-b");
    cache.upsert_entry(old.clone());
    cache.upsert_entry(other);
    let inode = cache.lookup_inode("/old").unwrap();
    std::thread::sleep(Duration::from_millis(5));
    let mut renamed = old;
    renamed.path = "/new".into();
    assert!(
        cache
            .reconcile_from(
                "/",
                vec![("node-a".into(), ListingOutcome::Answered(vec![renamed]))]
            )
            .is_empty()
    );
    assert_eq!(cache.lookup_inode("/new"), Some(inode));
    assert_eq!(cache.lookup_inode("/old"), None);
    assert!(cache.lookup_inode("/other").is_some());
    assert!(cache.entries.len() <= 1);
}

#[test]
fn queued_owner_removal_leaves_other_directory_contributions_visible() {
    use punkfs::db::persistent::PersistentDb;
    use std::sync::Arc;

    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(PersistentDb::open(&dir.path().join("catalog.redb")).unwrap());
    let mut cache = MetadataCache::new();
    cache.attach_db(db.clone(), None, Some(1)).unwrap();
    cache.insert_root("/", "/", FsEntryKind::Directory);
    let directory = |node: &str| {
        let mut entry = event_test_entry("/shared", node, node);
        entry.kind = FsEntryKind::Directory;
        entry.attr.kind = FsEntryKind::Directory;
        entry
    };
    cache.reconcile_from(
        "/",
        vec![
            ("a".into(), ListingOutcome::Answered(vec![directory("a")])),
            ("b".into(), ListingOutcome::Answered(vec![directory("b")])),
        ],
    );
    cache.upsert_entry(event_test_entry("/shared/child", "child", "b"));
    let inode = cache.lookup_inode("/shared").unwrap();
    cache.reconcile_from("/", vec![("a".into(), ListingOutcome::Answered(vec![]))]);
    let children = cache.lookup_children_of("/");
    assert_eq!(children.len(), 1);
    assert_eq!(children[0].inode, inode);
    assert_eq!(children[0].node_id, "b");
    assert_eq!(cache.lookup_children_of("/shared")[0].path, "/shared/child");
    cache.flush().unwrap();
    assert_eq!(db.get_by_inode(inode).unwrap().unwrap().node_id, "b");
    assert!(db.get_by_path("/shared/child").unwrap().is_some());
}

#[test]
fn database_write_failure_is_correlated_and_keeps_uncommitted_namespace() {
    use punkfs::db::persistent::PersistentDb;
    use std::sync::Arc;

    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("events.jsonl");
    let db = Arc::new(PersistentDb::open(&dir.path().join("catalog.redb")).unwrap());
    let first = db
        .upsert_entry(&event_test_entry("/committed", "first", "owner"))
        .unwrap();
    let (logger, mut guard) = telemetry::start(logger_config(&log, Severity::Trace)).unwrap();
    let mut cache = MetadataCache::with_logger(logger);
    cache.attach_db(db.clone(), None, Some(1)).unwrap();
    let operation = OperationContext::new();
    // Fault injection: the write transaction must reject an occupied inode
    // belonging to a different path rather than damage the reverse index.
    let mut pending = event_test_entry("/pending", "second", "owner");
    pending.inode = first.inode;
    cache.upsert_entry_in(&operation, pending);
    let failure = cache.flush().unwrap_err();
    assert!(failure.contains("duplicate or invalid inode"), "{failure}");
    assert!(cache.lookup_entry_by_path("/pending").is_some());
    assert!(
        cache
            .lookup_children_of("/")
            .iter()
            .any(|entry| entry.path == "/pending")
    );
    assert_eq!(db.get_inode("/pending").unwrap(), None);
    assert_eq!(
        db.get_path(first.inode).unwrap().as_deref(),
        Some("/committed")
    );
    assert!(guard.shutdown(Duration::from_secs(2)));
    assert!(
        events(&log)
            .iter()
            .any(|event| event["component"] == "metadata_db"
                && event["severity"] == "error"
                && event["operation"] == "upsert"
                && event["correlation_id"] == operation.id().to_string())
    );
}

#[test]
fn cache_events_obey_info_threshold() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("events.jsonl");
    let (logger, mut guard) = telemetry::start(logger_config(&path, Severity::Info)).unwrap();
    let mut cache = MetadataCache::with_logger(logger);
    let ctx = OperationContext::new();
    cache.upsert_entry_in(&ctx, event_test_entry("/file", "guid", "node-a"));
    cache.reconcile_from_in(
        &ctx,
        "/",
        vec![("node-a".into(), ListingOutcome::Unreachable)],
    );
    assert!(guard.shutdown(Duration::from_secs(2)));
    let records = events(&path);
    assert!(records.iter().any(|e| e["severity"] == "warning"));
    assert!(
        records
            .iter()
            .all(|e| e["severity"] != "debug" && e["severity"] != "trace")
    );
}

#[test]
fn persisted_conflicting_peer_survives_other_owner_missing_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let db = std::sync::Arc::new(
        punkfs::db::persistent::PersistentDb::open(&dir.path().join("catalog.redb")).unwrap(),
    );
    let mut cache = MetadataCache::new();
    cache
        .attach_db(db.clone(), Some(Duration::from_secs(5)), Some(64))
        .unwrap();
    let first = event_test_entry("/shared/conflict", "first-guid", "first");
    let second = event_test_entry("/shared/conflict", "second-guid", "second");
    let conflict = cache.reconcile_from(
        "/shared",
        vec![
            ("first".into(), ListingOutcome::Answered(vec![first])),
            ("second".into(), ListingOutcome::Answered(vec![second])),
        ],
    );
    assert_eq!(conflict, vec!["/shared/conflict"]);
    let inode = cache.lookup_inode("/shared/conflict").unwrap();
    cache.reconcile_from(
        "/shared/nested",
        vec![
            (
                "first".into(),
                ListingOutcome::Answered(vec![event_test_entry(
                    "/shared/nested/first",
                    "nested-a",
                    "first",
                )]),
            ),
            (
                "second".into(),
                ListingOutcome::Answered(vec![event_test_entry(
                    "/shared/nested/second",
                    "nested-b",
                    "second",
                )]),
            ),
        ],
    );
    cache.flush().unwrap();
    drop(cache);
    let mut cache = MetadataCache::new();
    cache
        .attach_db(db, Some(Duration::from_secs(5)), Some(2))
        .unwrap();
    cache.reconcile_from(
        "/shared",
        vec![
            ("first".into(), ListingOutcome::Missing),
            ("second".into(), ListingOutcome::Unreachable),
        ],
    );
    let survivor = cache
        .lookup_entry_by_path("/shared/conflict")
        .expect("other owner's conflict survives");
    assert_eq!(survivor.node_id, "second");
    assert_eq!(survivor.guid, "second-guid");
    assert_ne!(
        survivor.inode, inode,
        "different owners' files must not alias a FUSE inode"
    );
    let second_inode = survivor.inode;
    cache.reconcile_from(
        "/shared",
        vec![(
            "second".into(),
            ListingOutcome::Answered(vec![event_test_entry(
                "/shared/conflict",
                "second-guid",
                "second",
            )]),
        )],
    );
    assert_eq!(cache.lookup_inode("/shared/conflict"), Some(second_inode));
    assert!(cache.lookup_entry_by_path("/shared/nested/first").is_none());
    assert!(
        cache
            .lookup_entry_by_path("/shared/nested/second")
            .is_some()
    );
    cache.flush().unwrap();
}

#[test]
fn removed_directory_prunes_only_that_owners_cached_descendants() {
    let dir = tempfile::tempdir().unwrap();
    let db = std::sync::Arc::new(
        punkfs::db::persistent::PersistentDb::open(&dir.path().join("catalog.redb")).unwrap(),
    );
    let mut cache = MetadataCache::new();
    cache
        .attach_db(db, Some(Duration::from_secs(5)), Some(64))
        .unwrap();
    let mut first = event_test_entry("/shared", "dir-first", "first");
    first.kind = FsEntryKind::Directory;
    first.attr.kind = FsEntryKind::Directory;
    let mut second = event_test_entry("/shared", "dir-second", "second");
    second.kind = FsEntryKind::Directory;
    second.attr.kind = FsEntryKind::Directory;
    cache.reconcile_from(
        "/",
        vec![
            ("first".into(), ListingOutcome::Answered(vec![first])),
            ("second".into(), ListingOutcome::Answered(vec![second])),
        ],
    );
    cache.reconcile_from(
        "/shared",
        vec![
            (
                "first".into(),
                ListingOutcome::Answered(vec![event_test_entry("/shared/first", "first", "first")]),
            ),
            (
                "second".into(),
                ListingOutcome::Answered(vec![event_test_entry(
                    "/shared/second",
                    "second",
                    "second",
                )]),
            ),
        ],
    );
    cache.reconcile_from(
        "/",
        vec![
            ("first".into(), ListingOutcome::Answered(vec![])),
            ("second".into(), ListingOutcome::Unreachable),
        ],
    );
    assert!(cache.lookup_entry_by_path("/shared/first").is_none());
    assert!(cache.lookup_entry_by_path("/shared/second").is_some());
    assert_eq!(
        cache.lookup_entry_by_path("/shared").unwrap().node_id,
        "second"
    );
    cache.flush().unwrap();
}

#[test]
fn owner_startup_snapshot_keeps_conflicting_peer_contribution() {
    let dir = tempfile::tempdir().unwrap();
    let db = punkfs::db::persistent::PersistentDb::open(&dir.path().join("catalog.redb")).unwrap();
    let first = event_test_entry("/conflict", "first-guid", "first");
    let second = event_test_entry("/conflict", "second-guid", "second");
    db.reconcile_owner_snapshot("first", &[first]).unwrap();
    let (second_rows, conflicts) = db.reconcile_owner_snapshot("second", &[second]).unwrap();
    assert_eq!(conflicts, vec!["/conflict"]);
    let second_inode = second_rows[0].inode;
    assert_ne!(
        second_inode,
        db.get_by_path("/conflict").unwrap().unwrap().inode
    );
    db.reconcile_owner_snapshot("first", &[]).unwrap();
    let remaining = db.get_by_path("/conflict").unwrap().unwrap();
    assert_eq!(remaining.node_id, "second");
    assert_eq!(remaining.guid, "second-guid");
    assert_eq!(remaining.inode, second_inode);
}

#[test]
fn empty_peer_directories_are_persisted_and_missing_owner_markers_are_deleted() {
    use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("catalog.redb");
    let db = std::sync::Arc::new(punkfs::db::persistent::PersistentDb::open(&path).unwrap());
    let mut cache = MetadataCache::new();
    cache
        .attach_db(db.clone(), Some(Duration::from_secs(5)), Some(16))
        .unwrap();
    cache.reconcile_from(
        "/empty",
        vec![
            ("first".into(), ListingOutcome::Answered(vec![])),
            ("second".into(), ListingOutcome::Answered(vec![])),
        ],
    );
    cache.flush().unwrap();
    drop(cache);
    drop(db);
    let key_a = serde_json::to_string(&("first", "/empty")).unwrap();
    let key_b = serde_json::to_string(&("second", "/empty")).unwrap();
    {
        let db = Database::create(&path).unwrap();
        let txn = db.begin_read().unwrap();
        let table = txn
            .open_table(TableDefinition::<&str, u8>::new("owner_directories"))
            .unwrap();
        assert!(table.get(key_a.as_str()).unwrap().is_some());
        assert!(table.get(key_b.as_str()).unwrap().is_some());
    }
    let db = std::sync::Arc::new(punkfs::db::persistent::PersistentDb::open(&path).unwrap());
    let mut cache = MetadataCache::new();
    cache
        .attach_db(db.clone(), Some(Duration::from_secs(5)), Some(16))
        .unwrap();
    cache.reconcile_from(
        "/empty",
        vec![
            ("first".into(), ListingOutcome::Missing),
            ("second".into(), ListingOutcome::Unreachable),
        ],
    );
    cache.flush().unwrap();
    drop(cache);
    drop(db);
    let db = Database::create(&path).unwrap();
    let txn = db.begin_read().unwrap();
    let table = txn
        .open_table(TableDefinition::<&str, u8>::new("owner_directories"))
        .unwrap();
    assert!(table.get(key_a.as_str()).unwrap().is_none());
    assert!(table.get(key_b.as_str()).unwrap().is_some());
}

#[test]
fn renamed_peer_entry_keeps_inode_when_destination_was_already_claimed() {
    let dir = tempfile::tempdir().unwrap();
    let db = std::sync::Arc::new(
        punkfs::db::persistent::PersistentDb::open(&dir.path().join("catalog.redb")).unwrap(),
    );
    let mut cache = MetadataCache::new();
    cache
        .attach_db(db, Some(Duration::from_secs(5)), Some(64))
        .unwrap();
    cache.reconcile_from(
        "/",
        vec![
            (
                "first".into(),
                ListingOutcome::Answered(vec![event_test_entry(
                    "/destination",
                    "first-guid",
                    "first",
                )]),
            ),
            (
                "second".into(),
                ListingOutcome::Answered(vec![event_test_entry(
                    "/source",
                    "second-guid",
                    "second",
                )]),
            ),
        ],
    );
    let inode = cache.lookup_inode("/source").unwrap();
    assert_eq!(
        cache.reconcile_from(
            "/",
            vec![
                ("first".into(), ListingOutcome::Unreachable),
                (
                    "second".into(),
                    ListingOutcome::Answered(vec![event_test_entry(
                        "/destination",
                        "second-guid",
                        "second"
                    )])
                ),
            ]
        ),
        vec!["/destination"]
    );
    cache.reconcile_from(
        "/",
        vec![
            ("first".into(), ListingOutcome::Missing),
            ("second".into(), ListingOutcome::Unreachable),
        ],
    );
    assert_eq!(cache.lookup_inode("/destination"), Some(inode));
    assert!(cache.lookup_inode("/source").is_none());
    cache.flush().unwrap();
}

#[test]
fn startup_snapshot_preserves_moved_inode_through_a_destination_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let db = punkfs::db::persistent::PersistentDb::open(&dir.path().join("catalog.redb")).unwrap();
    let first = event_test_entry("/destination", "first-guid", "first");
    let second = event_test_entry("/source", "second-guid", "second");
    db.reconcile_owner_snapshot("first", &[first]).unwrap();
    let (rows, _) = db.reconcile_owner_snapshot("second", &[second]).unwrap();
    let inode = rows[0].inode;
    let (moved, conflicts) = db
        .reconcile_owner_snapshot(
            "second",
            &[event_test_entry("/destination", "second-guid", "second")],
        )
        .unwrap();
    assert_eq!(conflicts, vec!["/destination"]);
    assert_eq!(moved[0].inode, inode);
    db.reconcile_owner_snapshot("first", &[]).unwrap();
    assert_eq!(
        db.get_by_path("/destination").unwrap().unwrap().inode,
        inode
    );
    assert!(db.get_by_path("/source").unwrap().is_none());
}
