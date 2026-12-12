use super::{Node, addresses, require_fuse};
use std::{
    collections::BTreeSet,
    fs,
    time::{Duration, Instant},
};

#[test]
fn missing_peer_directory_removes_its_children_but_not_other_owners() {
    if !require_fuse() {
        return;
    }
    let addresses = addresses(3);
    let first_root = tempfile::tempdir().unwrap();
    let second_root = tempfile::tempdir().unwrap();
    fs::create_dir(first_root.path().join("shared")).unwrap();
    fs::create_dir(second_root.path().join("shared")).unwrap();
    fs::write(first_root.path().join("shared/first"), []).unwrap();
    fs::write(second_root.path().join("shared/second"), []).unwrap();
    let first = Node::start("first", first_root, addresses[0], &[]);
    let _second = Node::start("second", second_root, addresses[1], &[]);
    let reader = Node::start(
        "reader",
        tempfile::tempdir().unwrap(),
        addresses[2],
        &[
            ("first".into(), addresses[0]),
            ("second".into(), addresses[1]),
        ],
    );
    let listing = || -> Option<BTreeSet<String>> {
        Some(
            fs::read_dir(reader.path().join("shared"))
                .ok()?
                .map(|entry| entry.unwrap().file_name().into_string().unwrap())
                .collect(),
        )
    };
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if listing() == Some(BTreeSet::from(["first".into(), "second".into()])) {
            break;
        }
        assert!(Instant::now() < deadline, "both owners were not listed");
        std::thread::sleep(Duration::from_millis(50));
    }
    fs::remove_file(first.path().join("shared/first")).unwrap();
    fs::remove_dir(first.path().join("shared")).unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while listing() != Some(BTreeSet::from(["second".into()])) {
        assert!(
            Instant::now() < deadline,
            "missing owner's names were retained"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let events = super::listing_telemetry::events(&reader);
        if let Some(summary) = events.iter().find(|event| {
            event["component"] == "store.listing"
                && event["operation"] == "refresh"
                && event["fields"]["path"] == "/shared"
                && event["fields"]["missing"] == 1
                && event["fields"]["answered"] == 1
        }) {
            assert_eq!(summary["fields"]["complete"], true);
            assert!(events.iter().any(|event| {
                event["component"] == "operation.completed"
                    && event["operation"] == "list_directory"
                    && event["fields"]["grpc_code"] == "notfound"
                    && event["correlation_id"] == summary["correlation_id"]
            }));
            break;
        }
        assert!(
            Instant::now() < deadline,
            "missing owner outcome not logged"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}
