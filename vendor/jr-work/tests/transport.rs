use std::{
    future::Future,
    io,
    net::SocketAddr,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
    task::{Context, Poll},
    time::Duration,
};

use jr_work::{Handler, MAX_NOTIFICATION, MAX_PAYLOAD, WorkConnection, WorkError, WorkHub};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::{TcpListener, TcpStream},
    sync::{Barrier, Semaphore, mpsc},
    task::JoinHandle,
    time::{sleep, timeout},
};
use tokio_util::sync::CancellationToken;
use tonic::{
    Request, Response, Status,
    body::Body,
    codegen::http,
    server::{NamedService, UnaryService},
    transport::{
        Server,
        server::{Connected, TcpConnectInfo},
    },
};
use tonic_prost::ProstCodec;
use tower::Service;
use uuid::Uuid;

const LIMIT: Duration = Duration::from_secs(5);

async fn within<F: Future>(f: F) -> F::Output {
    timeout(LIMIT, f).await.expect("test deadline")
}

#[derive(Debug, PartialEq, Eq)]
enum Event {
    Notification(String, Uuid, Vec<u8>),
    Waiting(Uuid),
    Disconnected(String, Uuid),
}

struct TestHandler {
    events: mpsc::UnboundedSender<Event>,
    release: Semaphore,
    waiting_calls: AtomicUsize,
}

#[tonic::async_trait]
impl Handler for TestHandler {
    async fn request(&self, connection: WorkConnection, payload: Vec<u8>) -> Vec<u8> {
        assert!(!connection.is_closed());
        match payload.as_slice() {
            b"nested" => connection.request(b"reverse".to_vec()).await.unwrap(),
            b"wait" => {
                self.waiting_calls.fetch_add(1, SeqCst);
                let _ = self.events.send(Event::Waiting(connection.generation()));
                self.release.acquire().await.unwrap().forget();
                b"released".to_vec()
            }
            b"oversized reply" => vec![0; MAX_PAYLOAD + 1],
            _ => payload,
        }
    }

    fn notification(&self, connection: &WorkConnection, payload: Vec<u8>) {
        let _ = self.events.send(Event::Notification(
            connection.peer_id().into(),
            connection.generation(),
            payload,
        ));
    }

    fn disconnected(&self, peer: &str, generation: Uuid) {
        let _ = self
            .events
            .send(Event::Disconnected(peer.into(), generation));
    }
}

fn node(
    id: &str,
) -> (
    Arc<WorkHub>,
    Arc<TestHandler>,
    mpsc::UnboundedReceiver<Event>,
) {
    let (events, rx) = mpsc::unbounded_channel();
    let handler = Arc::new(TestHandler {
        events,
        release: Semaphore::new(0),
        waiting_calls: AtomicUsize::new(0),
    });
    (WorkHub::new(id, handler.clone()), handler, rx)
}

#[derive(Default)]
struct Sockets {
    accepted: AtomicUsize,
    live: AtomicUsize,
    current_fault: Mutex<CancellationToken>,
}

impl Sockets {
    fn break_current(&self) {
        let mut token = self.current_fault.lock().unwrap();
        token.cancel();
        *token = CancellationToken::new();
    }
}

struct TrackedTcp {
    stream: TcpStream,
    sockets: Arc<Sockets>,
    fault: CancellationToken,
    broken: Pin<Box<dyn Future<Output = ()> + Send>>,
}

impl TrackedTcp {
    fn check(&mut self, cx: &mut Context<'_>) -> io::Result<()> {
        if self.fault.is_cancelled() || self.broken.as_mut().poll(cx).is_ready() {
            Err(io::Error::new(
                io::ErrorKind::ConnectionReset,
                "test socket loss",
            ))
        } else {
            Ok(())
        }
    }
}

impl Drop for TrackedTcp {
    fn drop(&mut self) {
        self.sockets.live.fetch_sub(1, SeqCst);
    }
}

impl Connected for TrackedTcp {
    type ConnectInfo = TcpConnectInfo;
    fn connect_info(&self) -> Self::ConnectInfo {
        self.stream.connect_info()
    }
}

impl AsyncRead for TrackedTcp {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        self.check(cx)?;
        Pin::new(&mut self.stream).poll_read(cx, buf)
    }
}

impl AsyncWrite for TrackedTcp {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.check(cx)?;
        Pin::new(&mut self.stream).poll_write(cx, buf)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.check(cx)?;
        Pin::new(&mut self.stream).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

struct Listener {
    addr: SocketAddr,
    sockets: Arc<Sockets>,
    server: JoinHandle<()>,
}

impl Listener {
    async fn start(hub: &Arc<WorkHub>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let sockets = Arc::new(Sockets::default());
        let counters = sockets.clone();
        let incoming = async_stream::stream! {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                counters.accepted.fetch_add(1, SeqCst);
                counters.live.fetch_add(1, SeqCst);
                let token = counters.current_fault.lock().unwrap().clone();
                yield Ok::<_, io::Error>(TrackedTcp {
                    stream, sockets: counters.clone(), fault: token.clone(), broken: Box::pin(token.cancelled_owned()),
                });
            }
        };
        let work = hub.service();
        let server = tokio::spawn(async move {
            Server::builder()
                .add_service(work)
                .add_service(ProbeService)
                .serve_with_incoming(incoming)
                .await
                .unwrap();
        });
        Self {
            addr,
            sockets,
            server,
        }
    }

    fn url(&self) -> String {
        format!("http://{}", self.addr)
    }
}

impl Drop for Listener {
    fn drop(&mut self) {
        self.server.abort();
    }
}

#[derive(Clone, PartialEq, prost::Message)]
struct Probe {
    #[prost(uint32, tag = "1")]
    nonce: u32,
}

#[derive(Clone)]
struct ProbeService;

impl NamedService for ProbeService {
    const NAME: &'static str = "test.Probe";
}

impl Service<http::Request<Body>> for ProbeService {
    type Response = http::Response<Body>;
    type Error = std::convert::Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        struct Echo;
        impl UnaryService<Probe> for Echo {
            type Response = Probe;
            type Future = std::future::Ready<Result<Response<Probe>, Status>>;
            fn call(&mut self, request: Request<Probe>) -> Self::Future {
                std::future::ready(Ok(Response::new(request.into_inner())))
            }
        }
        assert_eq!(request.uri().path(), "/test.Probe/Echo");
        Box::pin(async move {
            Ok(tonic::server::Grpc::new(ProstCodec::default())
                .unary(Echo, request)
                .await)
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn work_shares_a_listener_with_unaries_and_does_not_shutdown_the_router() {
    let (a, _, _) = node("alpha");
    let (b, _, _) = node("bravo");
    let listener = Listener::start(&b).await;
    let work = within(a.peer("bravo", &listener.url()).work())
        .await
        .unwrap();
    let channel = within(
        tonic::transport::Endpoint::from_shared(listener.url())
            .unwrap()
            .connect(),
    )
    .await
    .unwrap();
    let mut client = tonic::client::Grpc::new(channel);
    let mut probe = async |nonce| {
        client.ready().await.unwrap();
        let response: Response<Probe> = client
            .unary(
                Request::new(Probe { nonce }),
                http::uri::PathAndQuery::from_static("/test.Probe/Echo"),
                ProstCodec::default(),
            )
            .await
            .unwrap();
        assert_eq!(response.into_inner().nonce, nonce);
    };
    within(probe(42)).await;
    assert_eq!(
        within(work.request(b"still up".to_vec())).await.unwrap(),
        b"still up"
    );
    b.shutdown();
    within(work.closed()).await;
    within(probe(43)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reverse_requests_and_notifications_use_the_inbound_socket() {
    let (a, _, mut a_events) = node("alpha");
    let (b, b_handler, mut b_events) = node("bravo");
    let listener = Listener::start(&b).await;
    // Alpha has no listener: Bravo can only service work on the inbound socket.
    let ab = within(a.peer("bravo", &listener.url()).work())
        .await
        .unwrap();
    let ba = within(b.peer("alpha", "http://127.0.0.1:0").work())
        .await
        .unwrap();
    let generation = ab.generation();
    assert_eq!(ba.generation(), generation);
    assert_eq!(ab.peer_id(), "bravo");
    assert_eq!(ba.peer_id(), "alpha");

    let pending = tokio::spawn({
        let ab = ab.clone();
        async move { ab.request(b"wait".to_vec()).await }
    });
    assert_eq!(
        within(b_events.recv()).await,
        Some(Event::Waiting(generation))
    );
    assert_eq!(
        within(ab.request(b"nested".to_vec())).await.unwrap(),
        b"reverse"
    );
    assert_eq!(
        within(ba.request(b"from inbound".to_vec())).await.unwrap(),
        b"from inbound"
    );
    ab.notify(b"to bravo".to_vec()).unwrap();
    ba.notify(b"to alpha".to_vec()).unwrap();
    assert_eq!(
        within(b_events.recv()).await,
        Some(Event::Notification(
            "alpha".into(),
            generation,
            b"to bravo".to_vec()
        ))
    );
    assert_eq!(
        within(a_events.recv()).await,
        Some(Event::Notification(
            "bravo".into(),
            generation,
            b"to alpha".to_vec()
        ))
    );
    assert!(!pending.is_finished());
    b_handler.release.add_permits(1);
    assert_eq!(within(pending).await.unwrap().unwrap(), b"released");

    assert_eq!(
        within(ab.request(vec![13; MAX_PAYLOAD])).await.unwrap(),
        vec![13; MAX_PAYLOAD]
    );
    assert_eq!(
        ab.request(vec![0; MAX_PAYLOAD + 1]).await,
        Err(WorkError::PayloadTooLarge)
    );
    assert_eq!(
        ab.notify(vec![0; MAX_NOTIFICATION + 1]),
        Err(WorkError::PayloadTooLarge)
    );
    assert_eq!(
        within(ab.request(b"oversized reply".to_vec())).await,
        Err(WorkError::PayloadTooLarge)
    );
    assert_eq!(listener.sockets.accepted.load(SeqCst), 1);
    assert_eq!(listener.sockets.live.load(SeqCst), 1);
    a.shutdown();
    assert!(ab.is_closed());
    within(ba.closed()).await;
    assert_eq!(
        a.peer("bravo", &listener.url()).work().await.unwrap_err(),
        WorkError::Closed
    );
    assert_eq!(
        within(b_events.recv()).await,
        Some(Event::Disconnected("alpha".into(), generation))
    );
    assert_eq!(
        within(a_events.recv()).await,
        Some(Event::Disconnected("bravo".into(), generation))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn simultaneous_acquisition_keeps_one_stable_generation_and_socket() {
    let (a, _, _) = node("alpha");
    let (b, _, _) = node("bravo");
    let al = Listener::start(&a).await;
    let bl = Listener::start(&b).await;
    let a_peer = a.peer("bravo", &bl.url());
    let b_peer = b.peer("alpha", &al.url());
    let gate = Arc::new(Barrier::new(8));
    let mut calls = Vec::new();
    for i in 0..8 {
        let gate = gate.clone();
        let peer = if i % 2 == 0 {
            a_peer.clone()
        } else {
            b_peer.clone()
        };
        calls.push(tokio::spawn(async move {
            gate.wait().await;
            peer.work().await.unwrap()
        }));
    }
    let mut connections = Vec::new();
    for call in calls {
        connections.push(within(call).await.unwrap());
    }
    let generation = connections[0].generation();
    for conn in &connections {
        assert_eq!(conn.generation(), generation);
        assert!(!conn.is_closed());
        assert_eq!(
            within(conn.request(b"echo".to_vec())).await.unwrap(),
            b"echo"
        );
    }
    within(async {
        while al.sockets.live.load(SeqCst) + bl.sockets.live.load(SeqCst) != 1 {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    let accepted = al.sockets.accepted.load(SeqCst) + bl.sockets.accepted.load(SeqCst);
    for _ in 0..10 {
        let (ab, ba) = within(async { tokio::join!(a_peer.work(), b_peer.work()) }).await;
        assert_eq!(ab.unwrap().generation(), generation);
        assert_eq!(ba.unwrap().generation(), generation);
    }
    assert_eq!(
        al.sockets.accepted.load(SeqCst) + bl.sockets.accepted.load(SeqCst),
        accepted
    );
    a.shutdown();
    b.shutdown();
    within(async {
        while al.sockets.live.load(SeqCst) + bl.sockets.live.load(SeqCst) != 0 {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn saturation_in_one_direction_does_not_block_reverse_work_or_notifications() {
    let (a, _, _) = node("alpha");
    let (b, b_handler, mut b_events) = node("bravo");
    let listener = Listener::start(&b).await;
    let ab = within(a.peer("bravo", &listener.url()).work())
        .await
        .unwrap();
    let ba = within(b.peer("alpha", "http://127.0.0.1:0").work())
        .await
        .unwrap();
    let generation = ab.generation();

    let mut pending = Vec::new();
    for _ in 0..16 {
        let ab = ab.clone();
        pending.push(tokio::spawn(
            async move { ab.request(b"wait".to_vec()).await },
        ));
        assert_eq!(
            within(b_events.recv()).await,
            Some(Event::Waiting(generation))
        );
    }
    assert_eq!(
        ab.request(b"over limit".to_vec()).await,
        Err(WorkError::Busy)
    );
    assert_eq!(
        within(ba.request(b"reverse still works".to_vec()))
            .await
            .unwrap(),
        b"reverse still works"
    );
    ab.notify(b"notify still works".to_vec()).unwrap();
    assert_eq!(
        within(b_events.recv()).await,
        Some(Event::Notification(
            "alpha".into(),
            generation,
            b"notify still works".to_vec()
        ))
    );
    b_handler.release.add_permits(pending.len());
    for task in pending {
        assert_eq!(within(task).await.unwrap().unwrap(), b"released");
    }
    assert!(!ab.is_closed());
    a.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn socket_loss_fences_old_handles_and_does_not_retry_pending_work() {
    let (a, _, mut a_events) = node("alpha");
    let (b, b_handler, mut b_events) = node("bravo");
    // Larger node dials in this case, so the smaller arbitrates inbound.
    let listener = Listener::start(&a).await;
    let ba_peer = b.peer("alpha", &listener.url());
    let ba = within(ba_peer.work()).await.unwrap();
    let ab = within(a.peer("bravo", "http://127.0.0.1:0").work())
        .await
        .unwrap();
    let old = ba.generation();
    let pending = tokio::spawn({
        let ab = ab.clone();
        async move { ab.request(b"wait".to_vec()).await }
    });
    assert_eq!(within(b_events.recv()).await, Some(Event::Waiting(old)));
    listener.sockets.break_current();
    assert_eq!(within(pending).await.unwrap(), Err(WorkError::Closed));
    within(ba.closed()).await;
    assert!(ab.is_closed());
    assert_eq!(ab.notify(vec![]), Err(WorkError::Closed));
    assert_eq!(ba.request(vec![]).await, Err(WorkError::Closed));
    assert_eq!(
        within(a_events.recv()).await,
        Some(Event::Disconnected("bravo".into(), old))
    );
    assert_eq!(
        within(b_events.recv()).await,
        Some(Event::Disconnected("alpha".into(), old))
    );
    let fresh = within(ba_peer.work()).await.unwrap();
    assert_ne!(fresh.generation(), old);
    assert_eq!(
        within(fresh.request(b"new generation".to_vec()))
            .await
            .unwrap(),
        b"new generation"
    );
    assert!(ba.is_closed());
    assert_eq!(b_handler.waiting_calls.load(SeqCst), 1);
    a.shutdown();
    within(fresh.closed()).await;
    assert_eq!(
        within(a_events.recv()).await,
        Some(Event::Disconnected("bravo".into(), fresh.generation()))
    );
    assert_eq!(
        within(b_events.recv()).await,
        Some(Event::Disconnected("alpha".into(), fresh.generation()))
    );
}
