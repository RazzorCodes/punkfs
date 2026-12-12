//! Exercise the managed Jackrabbit API over real control and work transports.
use jackrabbit::{
    Endpoint, MeshHandler, MeshSettings, Outcome, Peer, PeerClock, PeerMesh, StaticPeer,
    tcp::Incoming,
    work::{Handler, WorkConnection},
};
use std::{collections::HashSet, future::Future, io, pin::Pin, sync::Arc, time::Duration};
use tokio::{
    net::TcpListener,
    sync::{Notify, mpsc},
    time::timeout,
};

struct App {
    control: mpsc::UnboundedSender<(String, Vec<u8>)>,
    notices: mpsc::UnboundedSender<(String, Vec<u8>)>,
    started: Notify,
    release: Notify,
}
impl MeshHandler for App {
    fn registered(&self, _: &str, _: &str, _: Option<&str>) -> io::Result<()> {
        Ok(())
    }
    fn disconnected(&self, _: &str) {}
    fn discovery(&self, _: jackrabbit::DiscoveryEvent) {}
    fn incoming<'a>(
        &'a self,
        id: &'a str,
        frame: Incoming,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            if let Incoming::Delivery { message, .. } = frame {
                self.control
                    .send((id.to_owned(), message.payload.clone()))
                    .unwrap();
            }
        })
    }
}
#[tonic::async_trait]
impl Handler for App {
    async fn request(&self, _: WorkConnection, payload: Vec<u8>) -> Vec<u8> {
        if payload == b"blocked" {
            self.started.notify_one();
            self.release.notified().await;
        }
        payload
    }
    fn notification(&self, connection: &WorkConnection, payload: Vec<u8>) {
        self.notices
            .send((connection.peer_id().to_owned(), payload))
            .unwrap();
    }
    fn disconnected(&self, _: &str, _: uuid::Uuid) {}
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn managed_peer_addresses_control_and_shares_work_with_independent_notifications() {
    let clocks = tempfile::tempdir().unwrap();
    let mut listeners = Vec::new();
    for _ in 0..3 {
        listeners.push(TcpListener::bind("127.0.0.1:0").await.unwrap());
    }
    let addrs: Vec<_> = listeners.iter().map(|l| l.local_addr().unwrap()).collect();
    let ids = ["a", "b", "c"];
    let mut meshes = Vec::new();
    let mut apps = Vec::new();
    let mut controls = Vec::new();
    let mut notices = Vec::new();
    let mut servers = Vec::new();
    for (i, listener) in listeners.into_iter().enumerate() {
        let (control, control_rx) = mpsc::unbounded_channel();
        let (notice, notice_rx) = mpsc::unbounded_channel();
        let app = Arc::new(App {
            control,
            notices: notice,
            started: Notify::new(),
            release: Notify::new(),
        });
        let static_peers = (0..3)
            .filter(|&j| i != j)
            .map(|j| StaticPeer {
                id: ids[j].into(),
                endpoint: Endpoint::new("127.0.0.1", addrs[j].port()),
                allow_alias: false,
            })
            .collect();
        let mesh = PeerMesh::new_with_work(
            MeshSettings {
                local: Peer::new(ids[i], ["test", "enroll"]),
                listen: addrs[i],
                enrollment_kind: "enroll".into(),
                static_peers,
                known_ids: HashSet::new(),
                discovery: None,
            },
            PeerClock::open(&clocks.path().join(ids[i])).unwrap(),
            app.clone(),
            app.clone(),
        )
        .unwrap();
        let work = mesh.work_service().unwrap();
        let incoming = mesh.serve(listener);
        servers.push(tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(work)
                .serve_with_incoming(incoming)
                .await
        }));
        meshes.push(mesh);
        apps.push(app);
        controls.push(control_rx);
        notices.push(notice_rx);
    }
    timeout(Duration::from_secs(5), async {
        while meshes[0].peer("b").is_none()
            || meshes[1].peer("a").is_none()
            || meshes[0].peer("c").is_none()
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("mesh enrollment");
    assert!(meshes[0].peer("unknown").is_none());
    let b = meshes[0].peer("b").unwrap();
    assert_eq!(b.id(), "b");
    let msg = meshes[0]
        .message("test", "1", b"control".to_vec())
        .with_label("peer_id", "c");
    let mut publication = b.send(msg);
    assert_eq!(publication.recipients().collect::<Vec<_>>(), vec!["b"]);
    assert_eq!(
        timeout(Duration::from_secs(3), publication.outcome("b"))
            .await
            .unwrap(),
        Some(Outcome::Admitted)
    );
    assert_eq!(
        timeout(Duration::from_secs(3), controls[1].recv())
            .await
            .unwrap()
            .unwrap(),
        ("a".into(), b"control".to_vec())
    );
    assert!(
        timeout(Duration::from_millis(150), controls[2].recv())
            .await
            .is_err()
    );

    let ab = timeout(Duration::from_secs(5), b.work())
        .await
        .unwrap()
        .unwrap();
    let ba = timeout(Duration::from_secs(5), meshes[1].peer("a").unwrap().work())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ab.generation(), ba.generation());
    assert_eq!(b.work().await.unwrap().generation(), ab.generation());
    assert_eq!(ab.request(b"echo".to_vec()).await.unwrap(), b"echo");
    let blocked = tokio::spawn({
        let ab = ab.clone();
        async move { ab.request(b"blocked".to_vec()).await }
    });
    timeout(Duration::from_secs(3), apps[1].started.notified())
        .await
        .unwrap();
    ab.notify(b"notice".to_vec()).unwrap();
    assert_eq!(
        timeout(Duration::from_secs(3), notices[1].recv())
            .await
            .unwrap()
            .unwrap(),
        ("a".into(), b"notice".to_vec())
    );
    assert!(!blocked.is_finished());
    apps[1].release.notify_one();
    assert_eq!(blocked.await.unwrap().unwrap(), b"blocked");
    // Quiescing control must not preempt releases on an existing connection.
    meshes[0].quiesce();
    assert_eq!(ab.request(b"drain".to_vec()).await.unwrap(), b"drain");
    meshes[1].shutdown();
    timeout(Duration::from_secs(3), ab.closed()).await.unwrap();
    timeout(Duration::from_secs(5), async {
        while meshes[0].peer("b").is_some() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("control session retired");
    assert!(b.work().await.is_err());
    let mut offline = b.send(meshes[0].message("test", "1", Vec::new()));
    assert_eq!(offline.outcome("b").await, Some(Outcome::Offline));
    for mesh in meshes {
        mesh.shutdown();
    }
    for server in servers {
        server.abort();
    }
}
