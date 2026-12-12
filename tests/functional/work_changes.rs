//! Exercise the PunkFS application protocol against a real Jackrabbit work
//! connection and a real owner service, not a reference filesystem.
use jackrabbit::work::{Handler, WorkConnection, WorkHub};
use prost::Message;
use punkfs::{
    grpc::service::PunkFsService,
    punk_fs::{self as pb, punk_fs_client::PunkFsClient},
    telemetry::OperationContext,
};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;

use pb::{WorkOp, WorkRequest, WorkResponse};
struct Client(mpsc::UnboundedSender<pb::FileChange>);
#[tonic::async_trait]
impl Handler for Client {
    async fn request(&self, _: WorkConnection, _: Vec<u8>) -> Vec<u8> {
        vec![]
    }
    fn notification(&self, _: &WorkConnection, payload: Vec<u8>) {
        if let Ok(change) = pb::FileChange::decode(payload.as_slice()) {
            let _ = self.0.send(change);
        }
    }
    fn disconnected(&self, _: &str, _: uuid::Uuid) {}
}
async fn call<T: Message>(
    conn: &WorkConnection,
    guid: &str,
    op: WorkOp,
    body: T,
    ctx: &OperationContext,
) -> WorkResponse {
    let req = WorkRequest {
        operation: op as i32,
        guid: guid.into(),
        payload: body.encode_to_vec(),
        correlation_id: ctx.id().to_string(),
        ..Default::default()
    };
    WorkResponse::decode(conn.request(req.encode_to_vec()).await.unwrap().as_slice()).unwrap()
}
fn fds_for(path: &std::path::Path) -> usize {
    use std::os::unix::fs::MetadataExt;
    let wanted = std::fs::metadata(path).unwrap();
    std::fs::read_dir("/proc/self/fd")
        .unwrap()
        .filter_map(Result::ok)
        .filter_map(|e| std::fs::metadata(e.path()).ok())
        .filter(|m| m.dev() == wanted.dev() && m.ino() == wanted.ino())
        .count()
}
async fn await_fds(path: &std::path::Path, n: usize) {
    tokio::time::timeout(Duration::from_secs(3), async {
        while fds_for(path) != n {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("owner descriptors did not reach expected count");
}

#[tokio::test]
async fn guid_remains_authoritative_when_paths_are_absent_stale_or_reused() {
    let server = crate::common::TestServer::empty();
    server.seed("dir/f", b"original");
    let mut api = PunkFsClient::connect(server.url.clone()).await.unwrap();
    let guid = api
        .get_attr(pb::GetAttrRequest {
            path: "/dir/f".into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner()
        .attr
        .unwrap()
        .guid;
    api.rename(pb::RenameRequest {
        old_path: "/dir".into(),
        new_path: "/moved".into(),
        flags: 0,
    })
    .await
    .unwrap();
    server.seed("dir/f", b"replacement");
    let replacement = api
        .get_attr(pb::GetAttrRequest {
            path: "/dir/f".into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner()
        .attr
        .unwrap()
        .guid;
    assert_ne!(guid, replacement);
    let hub = WorkHub::new("reader", Arc::new(Client(mpsc::unbounded_channel().0)));
    let conn = hub.peer("test-node", &server.url).work().await.unwrap();
    let ctx = OperationContext::new();
    let open = |hint: &str, flags| pb::OpenFileRequest {
        path: hint.into(),
        flags,
        ..Default::default()
    };
    let opened = call(&conn, &guid, WorkOp::Open, open("", libc::O_RDWR), &ctx).await;
    assert_eq!(opened.code, 0);
    let opened = pb::OpenFileResponse::decode(opened.payload.as_slice()).unwrap();
    assert_eq!(opened.guid, guid);
    let read = || pb::ReadFileRequest {
        handle: opened.handle.clone(),
        length: 20,
        path: "/misleading/hint".into(),
        ..Default::default()
    };
    let release = || pb::ReleaseFileRequest {
        handle: opened.handle.clone(),
    };
    assert_eq!(
        call(&conn, &replacement, WorkOp::Read, read(), &ctx)
            .await
            .errno,
        Some(libc::ESTALE)
    );
    assert_eq!(
        call(&conn, &replacement, WorkOp::Release, release(), &ctx)
            .await
            .errno,
        Some(libc::ESTALE)
    );
    let ok = call(&conn, &guid, WorkOp::Read, read(), &ctx).await;
    assert_eq!(ok.code, 0);
    assert_eq!(
        pb::ReadFileResponse::decode(ok.payload.as_slice())
            .unwrap()
            .data,
        b"original"
    );
    assert_eq!(
        call(&conn, &guid, WorkOp::Release, release(), &ctx)
            .await
            .code,
        0
    );
    let trunc = open("/dir/f", libc::O_WRONLY | libc::O_TRUNC);
    assert_eq!(
        call(
            &conn,
            &uuid::Uuid::new_v4().to_string(),
            WorkOp::Open,
            trunc.clone(),
            &ctx
        )
        .await
        .errno,
        Some(libc::ESTALE)
    );
    assert_eq!(call(&conn, &guid, WorkOp::Open, trunc, &ctx).await.code, 0);
    assert_eq!(server.backing("dir/f"), b"replacement");
    assert!(server.backing("moved/f").is_empty());
    hub.shutdown();
}

#[tokio::test(flavor = "multi_thread")]
async fn work_handles_are_fenced_released_and_cleaned_on_disconnect() {
    let root = tempfile::tempdir().unwrap();
    let file = root.path().join("f");
    std::fs::write(&file, b"hello").unwrap();
    let service = PunkFsService::new(root.path(), "owner");
    let owner_hub = service.work_hub();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let serving_hub = owner_hub.clone();
    let server = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(service.grpc())
            .add_service(serving_hub.service())
            .serve_with_incoming_shutdown(
                tokio_stream::wrappers::TcpListenerStream::new(listener),
                async {
                    let _ = stopped.await;
                },
            )
            .await
            .unwrap();
    });
    let mut unary = PunkFsClient::connect(url.clone()).await.unwrap();
    let guid = unary
        .get_attr(pb::GetAttrRequest {
            path: "/f".into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner()
        .attr
        .unwrap()
        .guid;
    let (tx, mut rx) = mpsc::unbounded_channel();
    let hub = WorkHub::new("reader", Arc::new(Client(tx.clone())));
    let conn = hub.peer("owner", &url).work().await.unwrap();
    let ctx = OperationContext::new();
    let open = || pb::OpenFileRequest {
        path: "/f".into(),
        guid: guid.clone(),
        flags: libc::O_RDWR,
    };
    let result = call(&conn, &guid, WorkOp::Open, open(), &ctx).await;
    assert_eq!(result.code, 0, "{}", result.message);
    let handle = pb::OpenFileResponse::decode(result.payload.as_slice())
        .unwrap()
        .handle;
    await_fds(&file, 1).await;
    // Work tokens cannot be used by public legacy gRPC.
    let error = unary
        .read_file(pb::ReadFileRequest {
            handle: handle.clone(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(
        error
            .metadata()
            .get("x-punkfs-errno")
            .unwrap()
            .to_str()
            .unwrap(),
        libc::ESTALE.to_string()
    );
    // Conversely a legacy token is not valid on the work connection.
    let legacy = unary.open_file(open()).await.unwrap().into_inner().handle;
    let request = |token: String| pb::ReadFileRequest {
        handle: token,
        length: 5,
        ..Default::default()
    };
    assert_eq!(
        call(&conn, &guid, WorkOp::Read, request(legacy.clone()), &ctx)
            .await
            .errno,
        Some(libc::ESTALE)
    );
    unary
        .release_file(pb::ReleaseFileRequest { handle: legacy })
        .await
        .unwrap();
    let read = call(&conn, &guid, WorkOp::Read, request(handle.clone()), &ctx).await;
    assert_eq!(
        pb::ReadFileResponse::decode(read.payload.as_slice())
            .unwrap()
            .data,
        b"hello"
    );
    let (writer_tx, mut writer_rx) = mpsc::unbounded_channel();
    let writer_hub = WorkHub::new("writer", Arc::new(Client(writer_tx)));
    let writer_conn = writer_hub.peer("owner", &url).work().await.unwrap();
    let writer_open = call(&writer_conn, &guid, WorkOp::Open, open(), &ctx).await;
    let writer_handle = pb::OpenFileResponse::decode(writer_open.payload.as_slice())
        .unwrap()
        .handle;
    let same_peer_reader = call(&writer_conn, &guid, WorkOp::Open, open(), &ctx).await;
    let same_peer_handle = pb::OpenFileResponse::decode(same_peer_reader.payload.as_slice())
        .unwrap()
        .handle;
    assert_ne!(same_peer_handle, writer_handle);
    let peer_origin = OperationContext::new();
    let wrote = call(
        &writer_conn,
        &guid,
        WorkOp::Write,
        pb::WriteFileRequest {
            handle: writer_handle.clone(),
            data: b"Y".to_vec(),
            ..Default::default()
        },
        &peer_origin,
    )
    .await;
    assert_eq!(
        pb::WriteFileResponse::decode(wrote.payload.as_slice())
            .unwrap()
            .written,
        1
    );
    let peer_change = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(peer_change.correlation_id, peer_origin.id().to_string());
    assert_eq!(peer_change.recipient_handle, handle);
    let same_peer_change = tokio::time::timeout(Duration::from_secs(3), writer_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(same_peer_change.recipient_handle, same_peer_handle);
    assert_eq!(
        same_peer_change.correlation_id,
        peer_origin.id().to_string()
    );
    assert!(same_peer_change.data_changed);
    let metadata_origin = OperationContext::new();
    let changed = call(
        &writer_conn,
        &guid,
        WorkOp::Setattr,
        pb::SetAttrRequest {
            handle: writer_handle.clone(),
            mode: Some(0o640),
            ..Default::default()
        },
        &metadata_origin,
    )
    .await;
    assert_eq!(changed.code, 0, "{}", changed.message);
    for (receiver, reader) in [(&mut rx, &handle), (&mut writer_rx, &same_peer_handle)] {
        let change = tokio::time::timeout(Duration::from_secs(3), receiver.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&change.recipient_handle, reader);
        assert_eq!(change.correlation_id, metadata_origin.id().to_string());
        assert!(change.metadata_changed);
        assert!(!change.data_changed);
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(150), writer_rx.recv())
            .await
            .is_err()
    );
    assert_eq!(
        call(
            &writer_conn,
            &guid,
            WorkOp::Release,
            pb::ReleaseFileRequest {
                handle: writer_handle
            },
            &ctx
        )
        .await
        .code,
        0
    );
    let origin = OperationContext::new();
    unary
        .write_file(origin.request(pb::WriteFileRequest {
            path: "/f".into(),
            data: b"z".to_vec(),
            ..Default::default()
        }))
        .await
        .unwrap();
    let change = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(change.guid, guid);
    assert_eq!(change.recipient_handle, handle);
    assert_eq!(change.correlation_id, origin.id().to_string());
    let after_close = tokio::time::timeout(Duration::from_secs(3), writer_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(after_close.recipient_handle, same_peer_handle);
    assert_eq!(after_close.correlation_id, origin.id().to_string());
    assert!(
        tokio::time::timeout(Duration::from_millis(150), writer_rx.recv())
            .await
            .is_err()
    );
    writer_hub.shutdown();
    await_fds(&file, 1).await;
    unary
        .rename(pb::RenameRequest {
            old_path: "/f".into(),
            new_path: "/renamed".into(),
            flags: 0,
        })
        .await
        .unwrap();
    let rename_change = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rename_change.recipient_handle, handle);
    assert_eq!(rename_change.guid, guid);
    assert!(rename_change.metadata_changed);
    assert!(!rename_change.data_changed);
    let renamed = call(&conn, &guid, WorkOp::Read, request(handle.clone()), &ctx).await;
    assert_eq!(
        pb::ReadFileResponse::decode(renamed.payload.as_slice())
            .unwrap()
            .data,
        b"zello"
    );
    unary
        .rename(pb::RenameRequest {
            old_path: "/renamed".into(),
            new_path: "/f".into(),
            flags: 0,
        })
        .await
        .unwrap();
    let rename_back = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rename_back.recipient_handle, handle);
    let release = call(
        &conn,
        &guid,
        WorkOp::Release,
        pb::ReleaseFileRequest {
            handle: handle.clone(),
        },
        &ctx,
    )
    .await;
    assert_eq!(release.code, 0);
    await_fds(&file, 0).await;
    assert_eq!(
        call(&conn, &guid, WorkOp::Read, request(handle), &ctx)
            .await
            .errno,
        Some(libc::ESTALE)
    );
    let result = call(&conn, &guid, WorkOp::Open, open(), &ctx).await;
    let stale = pb::OpenFileResponse::decode(result.payload.as_slice())
        .unwrap()
        .handle;
    await_fds(&file, 1).await;
    hub.shutdown();
    tokio::time::timeout(Duration::from_secs(3), conn.closed())
        .await
        .unwrap();
    await_fds(&file, 0).await;
    let replacement = WorkHub::new("reader", Arc::new(Client(tx)));
    let new_conn = replacement.peer("owner", &url).work().await.unwrap();
    assert_ne!(new_conn.generation(), conn.generation());
    assert_eq!(
        call(&new_conn, &guid, WorkOp::Read, request(stale), &ctx)
            .await
            .errno,
        Some(libc::ESTALE)
    );
    unary
        .write_file(pb::WriteFileRequest {
            path: "/f".into(),
            data: b"n".to_vec(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(150), rx.recv())
            .await
            .is_err()
    );
    replacement.shutdown();
    owner_hub.shutdown();
    let _ = stop.send(());
    server.await.unwrap();
}
