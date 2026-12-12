use punkfs::config::parser::parse_from;
use std::time::Duration;

#[test]
fn parser_initializes_cli_overrides_and_relative_toml_paths() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("punkfs.toml");
    std::fs::write(
        &path,
        r#"
mountpoint = "backing"
node_id = "toml-node"
listen = "127.0.0.1:6000"
db_path = "state/catalog.redb"
cache_ttl_ms = 12
cache_max_entries = 9
discovery_interface = "lo"
discovery_timeout_secs = 7
route_console = true
[peers]
old = "http://127.0.0.1:1"
"#,
    )
    .unwrap();
    let config = parse_from(
        [
            "--config",
            path.to_str().unwrap(),
            "/cli",
            "cli-node",
            "--listen",
            "127.0.0.1:7000",
            "--db-path",
            "cli.redb",
            "new=http://127.0.0.1:2",
        ],
        None,
        Some("false"),
    )
    .unwrap();
    assert_eq!(config.mountpoint, std::path::Path::new("/cli"));
    assert_eq!(config.node_id, "cli-node");
    assert_eq!(config.listen.unwrap().port(), 7000);
    assert_eq!(config.db_path, std::path::Path::new("cli.redb"));
    assert_eq!(
        config.peers,
        vec![("new".into(), "http://127.0.0.1:2".into())]
    );
    assert_eq!(config.discovery_interface.as_deref(), Some("lo"));
    assert_eq!(config.discovery_timeout, Duration::from_secs(7));
    assert_eq!(config.cache_ttl, Duration::from_millis(12));
    assert_eq!(config.cache_max_entries, 9);
    assert!(!config.route_console);

    let file = parse_from(std::iter::empty::<String>(), Some(&path), None).unwrap();
    assert_eq!(file.mountpoint, dir.path().join("backing"));
    assert_eq!(file.db_path, dir.path().join("state/catalog.redb"));
    assert_eq!(file.node_id, "toml-node");
    assert!(file.route_console);
}

#[test]
fn parser_rejects_invalid_input_and_missing_explicit_file() {
    assert!(parse_from(["--listen"], None, None).is_err());
    assert!(
        parse_from(
            ["--listen", "127.0.0.1:1", "--listen", "127.0.0.1:2"],
            None,
            None
        )
        .is_err()
    );
    assert!(parse_from(["/mnt", "node"], None, Some("yes")).is_err());
    let default_config = parse_from(["/mnt", "node"], None, None).unwrap();
    assert_eq!(default_config.discovery_timeout, Duration::from_secs(60));
    assert_eq!(default_config.discovery_interface, None);
    let dir = tempfile::tempdir().unwrap();
    let invalid = dir.path().join("invalid.toml");
    std::fs::write(&invalid, "discovery_timeout_secs = -1\n").unwrap();
    assert!(parse_from(["/mnt", "node"], Some(&invalid), None).is_err());
    let missing = dir.path().join("missing.toml");
    assert!(
        parse_from(
            ["--config", missing.to_str().unwrap(), "/mnt", "node"],
            None,
            None
        )
        .is_err()
    );
}

#[test]
fn discovery_rejects_node_ids_that_do_not_fit_in_avahi_txt() {
    for (len, rejected) in [(125, false), (126, true)] {
        let dir = tempfile::tempdir().unwrap();
        let err = punkfs::run(punkfs::NodeConfig {
            mountpoint: dir.path().join("not-a-directory"),
            node_id: "é".repeat(len / 2) + &"x".repeat(len % 2),
            listen: "127.0.0.1:0".parse().unwrap(),
            peers: Vec::new(),
            discovery_interface: Some("lo".into()),
            discovery_timeout: Duration::from_secs(1),
            route_console: false,
            allow_other: false,
            db_path: None,
            cache_ttl: None,
            cache_max_entries: None,
        })
        .unwrap_err();
        assert_eq!(
            err.to_string()
                .contains("at most 125 bytes for Avahi discovery"),
            rejected,
            "{err}"
        );
    }
}

#[test]
fn shared_mount_is_explicit_in_cli_or_toml() {
    assert!(
        !parse_from(["/mnt", "node"], None, None)
            .unwrap()
            .allow_other
    );
    assert!(
        parse_from(["--allow-other", "/mnt", "node"], None, None)
            .unwrap()
            .allow_other
    );
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("punkfs.toml");
    std::fs::write(&path, "allow_other = true").unwrap();
    assert!(
        parse_from(["/mnt", "node"], Some(&path), None)
            .unwrap()
            .allow_other
    );
    std::fs::write(&path, "allow_other = 'yes'").unwrap();
    assert!(parse_from(["/mnt", "node"], Some(&path), None).is_err());
}

#[test]
fn database_initializer_opens_persists_and_reports_open_errors() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("metadata.redb");
    let db = punkfs::db::open(&path).unwrap();
    assert!(path.exists());
    drop(db);
    assert!(punkfs::db::open(&path).is_ok());
    assert!(punkfs::db::open(dir.path()).is_err());
}

#[test]
fn incompatible_catalog_is_rejected_without_deleting_or_rewriting_it() {
    use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("catalog.redb");
    let db = Database::create(&path).unwrap();
    let txn = db.begin_write().unwrap();
    {
        let mut meta = txn
            .open_table(TableDefinition::<&str, u64>::new("meta"))
            .unwrap();
        meta.insert("next_inode", 42).unwrap();
    }
    txn.commit().unwrap();
    drop(db);
    let error = match punkfs::db::persistent::PersistentDb::open(&path) {
        Ok(_) => panic!("unversioned database must not be opened"),
        Err(error) => error.to_string(),
    };
    assert!(
        error.contains("incompatible punkfs catalog schema"),
        "{error}"
    );
    assert!(path.exists());
    let db = Database::create(&path).unwrap();
    let txn = db.begin_read().unwrap();
    let meta = txn
        .open_table(TableDefinition::<&str, u64>::new("meta"))
        .unwrap();
    assert_eq!(meta.get("next_inode").unwrap().unwrap().value(), 42);
    assert!(meta.get("catalog_schema").unwrap().is_none());
}
