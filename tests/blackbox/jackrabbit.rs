use super::{Node, addresses, require_fuse};
use prost::Message as _;
use std::{
    collections::BTreeSet,
    fs,
    time::{Duration, Instant},
};
#[test]
fn directory_listing_larger_than_jackrabbit_payload_is_one_normal_grpc_listing() {
    if !require_fuse() {
        return;
    }
    let addr = addresses(2);
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("large");
    fs::create_dir(&dir).unwrap();
    let mut expected = BTreeSet::new();
    for n in 0..800 {
        let name = format!("{n:04}-{}", "x".repeat(180));
        fs::write(dir.join(&name), []).unwrap();
        expected.insert(name);
    }
    let _owner = Node::start("owner", root, addr[0], &[]);
    let client = Node::start(
        "reader",
        tempfile::tempdir().unwrap(),
        addr[1],
        &[("owner".into(), addr[0])],
    );
    let deadline = Instant::now() + Duration::from_secs(8);
    while !fs::read_dir(client.path())
        .unwrap()
        .any(|e| e.unwrap().file_name() == "large")
    {
        assert!(Instant::now() < deadline);
    }
    let names: BTreeSet<_> = fs::read_dir(client.path().join("large"))
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    assert_eq!(names, expected);
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        use punkfs::punk_fs::{ListDirectoryRequest, punk_fs_client::PunkFsClient};
        let mut rpc = PunkFsClient::connect(format!("http://{}", addr[0]))
            .await
            .unwrap();
        let listing = rpc
            .list_directory(ListDirectoryRequest {
                path: "/large".into(),
            })
            .await
            .unwrap()
            .into_inner();
        assert!(listing.encoded_len() > 128 * 1024);
        assert_eq!(listing.entries.len(), expected.len());
    });
}
