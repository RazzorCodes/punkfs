use punkfs::punk_fs::punk_fs_client::PunkFsClient;
use punkfs::punk_fs::{
    GetAttrRequest, OpenFileRequest, ReadFileRequest, ReleaseFileRequest, WriteFileRequest,
};

use crate::common::TestServer;

fn assert_errno(status: tonic::Status, errno: i32) {
    assert_eq!(
        status
            .metadata()
            .get("x-punkfs-errno")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse::<i32>().ok()),
        Some(errno),
        "{status}"
    );
}

#[tokio::test]
async fn owner_applies_native_append_and_pins_each_description() {
    let server = TestServer::empty();
    server.seed("file", b"seed");
    let mut a = PunkFsClient::connect(server.url.clone()).await.unwrap();
    let mut b = PunkFsClient::connect(server.url.clone()).await.unwrap();
    let guid = a
        .get_attr(GetAttrRequest {
            path: "/file".into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner()
        .attr
        .unwrap()
        .guid;
    let open = OpenFileRequest {
        path: "/file".into(),
        guid,
        flags: libc::O_RDWR | libc::O_APPEND,
    };
    let first = a.open_file(open.clone()).await.unwrap().into_inner().handle;
    let second = b.open_file(open.clone()).await.unwrap().into_inner().handle;
    assert_ne!(first, second);

    let write = |handle: &String, data: &[u8]| WriteFileRequest {
        handle: handle.clone(),
        data: data.to_vec(),
        offset: 0,
        ..Default::default()
    };
    let (one, two) = tokio::join!(
        a.write_file(write(&first, b"AAAA")),
        b.write_file(write(&second, b"BBBB"))
    );
    assert_eq!(one.unwrap().into_inner().written, 4);
    assert_eq!(two.unwrap().into_inner().written, 4);
    let mut data = server.backing("file");
    assert!(
        data == b"seedAAAABBBB" || data == b"seedBBBBAAAA",
        "{data:?}"
    );

    // A mount forwards dirty-page writeback as positional even if the file
    // was opened for append, then forwards the actual append status again.
    assert_eq!(
        b.write_file(WriteFileRequest {
            flags: Some(libc::O_RDWR),
            ..write(&second, b"Z")
        })
        .await
        .unwrap()
        .into_inner()
        .written,
        1
    );
    assert_eq!(
        b.write_file(WriteFileRequest {
            flags: Some(libc::O_RDWR | libc::O_APPEND),
            ..write(&second, b"+")
        })
        .await
        .unwrap()
        .into_inner()
        .written,
        1
    );
    data[0] = b'Z';
    data.push(b'+');
    assert_eq!(server.backing("file"), data);

    let ro = a
        .open_file(OpenFileRequest {
            flags: libc::O_RDONLY,
            ..open.clone()
        })
        .await
        .unwrap()
        .into_inner()
        .handle;
    assert_errno(
        a.write_file(write(&ro, b"!")).await.unwrap_err(),
        libc::EBADF,
    );
    a.release_file(ReleaseFileRequest { handle: ro })
        .await
        .unwrap();

    std::fs::remove_file(server.root().join("file")).unwrap();
    server.seed("file", b"replacement");
    // A stale name lookup must not truncate a replacement. Force fresh GUID
    // assignment so this assertion does not depend on fallback-by-name.
    a.get_attr(GetAttrRequest {
        path: "/file".into(),
        ..Default::default()
    })
    .await
    .unwrap();
    assert_errno(
        a.open_file(OpenFileRequest {
            flags: libc::O_WRONLY | libc::O_TRUNC,
            ..open
        })
        .await
        .unwrap_err(),
        libc::ESTALE,
    );
    a.release_file(ReleaseFileRequest {
        handle: first.clone(),
    })
    .await
    .unwrap();
    assert_errno(
        a.write_file(write(&first, b"!")).await.unwrap_err(),
        libc::ESTALE,
    );
    assert_eq!(
        b.write_file(write(&second, b"!"))
            .await
            .unwrap()
            .into_inner()
            .written,
        1
    );
    let read = b
        .read_file(ReadFileRequest {
            handle: second.clone(),
            length: 64,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner()
        .data;
    assert_eq!(read, [data.as_slice(), b"!"].concat());
    assert_eq!(server.backing("file"), b"replacement");
    b.release_file(ReleaseFileRequest { handle: second })
        .await
        .unwrap();
}
