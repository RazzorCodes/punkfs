//! Deterministic RPC races: hold an already-produced owner response while a
//! newer mutation completes, then verify it cannot roll the catalog back.
use pb::punk_fs_server::{PunkFs, PunkFsServer};
use punkfs::{
    FsNode, SetattrChanges, Store, StoreApi, grpc::service::PunkFsService, punk_fs as pb,
    telemetry::OperationContext,
};
use std::{
    net::TcpListener,
    sync::{
        Arc,
        atomic::{AtomicU8, Ordering},
        mpsc,
    },
    time::Duration,
};

struct DelayedOwner {
    service: Arc<PunkFsService>,
    armed: Arc<AtomicU8>,
    started: mpsc::Sender<()>,
    resume: Arc<tokio::sync::Notify>,
}

impl DelayedOwner {
    async fn wait_if_armed(&self, operation: u8) {
        if self
            .armed
            .compare_exchange(operation, 0, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
        {
            self.started.send(()).unwrap();
            self.resume.notified().await;
        }
    }
}

macro_rules! owner_service {
    ($(($method:ident, $request:ty, $response:ty)),* $(,)?) => {
        #[tonic::async_trait]
        impl PunkFs for DelayedOwner {
            async fn list_directory(&self, request: tonic::Request<pb::ListDirectoryRequest>) -> Result<tonic::Response<pb::ListDirectoryResponse>, tonic::Status> {
                let response = self.service.list_directory(request).await;
                self.wait_if_armed(1).await;
                response
            }
            async fn get_attr(&self, request: tonic::Request<pb::GetAttrRequest>) -> Result<tonic::Response<pb::GetAttrResponse>, tonic::Status> {
                let response = self.service.get_attr(request).await;
                self.wait_if_armed(2).await;
                response
            }
            $(async fn $method(&self, request: tonic::Request<$request>) -> Result<tonic::Response<$response>, tonic::Status> {
                self.service.$method(request).await
            })*
        }
    };
}
owner_service!(
    (read_link, pb::ReadLinkRequest, pb::ReadLinkResponse),
    (read_file, pb::ReadFileRequest, pb::ReadFileResponse),
    (open_file, pb::OpenFileRequest, pb::OpenFileResponse),
    (
        release_file,
        pb::ReleaseFileRequest,
        pb::ReleaseFileResponse
    ),
    (write_file, pb::WriteFileRequest, pb::WriteFileResponse),
    (fsync_file, pb::FsyncFileRequest, pb::FsyncFileResponse),
    (set_attr, pb::SetAttrRequest, pb::SetAttrResponse),
    (get_xattr, pb::XattrRequest, pb::XattrResponse),
    (list_xattr, pb::XattrRequest, pb::XattrResponse),
    (set_xattr, pb::XattrRequest, pb::XattrResponse),
    (remove_xattr, pb::XattrRequest, pb::XattrResponse),
    (stat_fs, pb::StatFsRequest, pb::StatFsResponse),
    (remove_file, pb::RemoveFileRequest, pb::RemoveFileResponse),
    (remove_dir, pb::RemoveDirRequest, pb::RemoveDirResponse),
    (rename, pb::RenameRequest, pb::RenameResponse),
    (shutdown, pb::ShutdownRequest, pb::ShutdownResponse),
);

#[test]
fn older_listing_and_attribute_responses_cannot_overwrite_a_mutation() {
    let root = tempfile::tempdir().unwrap();
    std::fs::write(root.path().join("file"), b"old").unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    listener.set_nonblocking(true).unwrap();
    let rt = tokio::runtime::Runtime::new().unwrap();
    let armed = Arc::new(AtomicU8::new(0));
    let resume = Arc::new(tokio::sync::Notify::new());
    let (started_tx, started_rx) = mpsc::channel();
    let service = DelayedOwner {
        service: PunkFsService::new(root.path(), "owner"),
        armed: armed.clone(),
        started: started_tx,
        resume: resume.clone(),
    };
    let incoming = rt.block_on(async {
        tokio_stream::wrappers::TcpListenerStream::new(
            tokio::net::TcpListener::from_std(listener).unwrap(),
        )
    });
    let server = rt.spawn(async move {
        tonic::transport::Server::builder()
            .add_service(PunkFsServer::new(service))
            .serve_with_incoming(incoming)
            .await
            .unwrap();
    });
    let store = Arc::new(
        Store::new_nodes(
            &[("owner".into(), format!("http://{addr}"))],
            FsNode {
                node_id: "client".into(),
            },
        )
        .unwrap(),
    );
    let ctx = OperationContext::new();
    store.ensure_listed_in(&ctx, "/").unwrap();
    for (kind, size) in [(1, 9), (2, 15)] {
        armed.store(kind, Ordering::SeqCst);
        let worker = store.clone();
        let old = std::thread::spawn(move || {
            let ctx = OperationContext::new();
            if kind == 1 {
                worker.ensure_listed_in(&ctx, "/").map(|_| ())
            } else {
                worker.refresh_in(&ctx, "/file").map(|_| ())
            }
        });
        started_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("old response not held");
        store
            .setattr_in(
                &ctx,
                "/file",
                SetattrChanges {
                    size: Some(size),
                    ..Default::default()
                },
            )
            .unwrap();
        resume.notify_one();
        let superseded = old.join().unwrap();
        assert!(superseded.is_err(), "old response must be fenced");
        assert_eq!(
            store
                .catalog_path_in(&ctx, "/file")
                .unwrap()
                .unwrap()
                .attr
                .stat
                .size,
            size
        );
    }
    server.abort();
}
