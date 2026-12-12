use std::{
    future::Future,
    io,
    net::SocketAddr,
    pin::Pin,
    task::{Context, Poll},
};

use futures_core::Stream;
use hyper_util::rt::TokioIo;
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::TcpStream,
};
use tonic::{
    Code, Request, Response, Status, Streaming,
    transport::{Channel, Endpoint},
};

use super::*;

mod wire {
    tonic::include_proto!("jackrabbit.work.v1");
}

use wire::work_transport_server::{WorkTransport, WorkTransportServer};
use wire::{Control, Open, ReplyCode, work_transport_client::WorkTransportClient};
pub(super) use wire::{Frame, Reply, Request as WireRequest, frame::Body};

const FRAME_LIMIT: usize = MAX_PAYLOAD + 1024;
const HEARTBEAT: Duration = Duration::from_secs(3);
const RECEIVE_IDLE: Duration = Duration::from_secs(12);

type StreamOf<T> = Pin<Box<dyn Stream<Item = T> + Send + 'static>>;

struct FrameStream(StreamOf<Frame>);

impl Stream for FrameStream {
    type Item = Frame;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Frame>> {
        self.0.as_mut().poll_next(cx)
    }
}

/// Mountable tonic 0.14 service returned by [`WorkHub::service`].
pub type WorkService = WorkTransportServer<Server>;

pub struct Server(Arc<WorkHub>);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Origin {
    Outbound,
    Inbound {
        local: Option<SocketAddr>,
        remote: Option<SocketAddr>,
    },
}

fn origin<T>(request: &Request<T>) -> Origin {
    Origin::Inbound {
        local: request.local_addr(),
        remote: request.remote_addr(),
    }
}

pub(super) fn service(hub: Arc<WorkHub>) -> WorkService {
    WorkTransportServer::new(Server(hub))
        .max_decoding_message_size(FRAME_LIMIT)
        .max_encoding_message_size(FRAME_LIMIT)
}

impl From<Body> for Frame {
    fn from(body: Body) -> Self {
        Self { body: Some(body) }
    }
}

fn control(value: Control) -> Frame {
    Frame::from(Body::Control(value as i32))
}

async fn expect_control(stream: &mut Streaming<Frame>, expected: Control) -> Result<(), Status> {
    match stream.message().await?.and_then(|f| f.body) {
        Some(Body::Control(n)) if n == expected as i32 => Ok(()),
        _ => Err(Status::failed_precondition(
            "unexpected work handshake frame",
        )),
    }
}

async fn read_open(hub: &WorkHub, stream: &mut Streaming<Frame>) -> Result<(String, Uuid), Status> {
    let _permit = hub
        .openings
        .try_acquire()
        .map_err(|_| Status::resource_exhausted("too many work handshakes"))?;
    let body = tokio::select! {
        biased;
        _ = hub.stop.cancelled() => return Err(Status::unavailable("work hub stopped")),
        msg = time::timeout(HANDSHAKE_TIMEOUT, stream.message()) => {
            msg.map_err(|_| Status::deadline_exceeded("work hello timed out"))??.and_then(|frame| frame.body)
        }
    };
    let Some(Body::Open(open)) = body else {
        return Err(Status::invalid_argument("expected work hello"));
    };
    if open.peer != hub.id || !hub.valid_peer(&open.node) {
        return Err(Status::invalid_argument("invalid work peer"));
    }
    let generation = Uuid::from_slice(&open.generation)
        .map_err(|_| Status::invalid_argument("invalid work generation"))?;
    if generation.is_nil() {
        return Err(Status::invalid_argument("empty work generation"));
    }
    Ok((open.node, generation))
}

fn as_status(error: WorkError) -> Status {
    match error {
        WorkError::Busy => Status::already_exists("work rendezvous already reserved"),
        WorkError::Closed => Status::unavailable("work hub stopped"),
        WorkError::InvalidPeer => Status::invalid_argument("invalid work peer"),
        _ => Status::internal("work setup failed"),
    }
}

fn from_status(error: Status) -> WorkError {
    match error.code() {
        Code::AlreadyExists | Code::ResourceExhausted => WorkError::Busy,
        Code::DeadlineExceeded => WorkError::Timeout,
        _ => WorkError::Transport(error.to_string()),
    }
}

#[tonic::async_trait]
impl WorkTransport for Server {
    type IoStream = StreamOf<Result<Frame, Status>>;
    type NotificationsStream = StreamOf<Result<Frame, Status>>;

    async fn io(
        &self,
        request: Request<Streaming<Frame>>,
    ) -> Result<Response<Self::IoStream>, Status> {
        let origin = origin(&request);
        let mut incoming = request.into_inner();
        let (peer, generation) = read_open(&self.0, &mut incoming).await?;
        let slot = self.0.slot(&peer).map_err(as_status)?;
        let (core, queues, guard) = Core::new(&self.0, &peer, generation, slot, origin);
        // The smaller node reserves a candidate before sending Open (outbound)
        // or before returning Accepted (inbound). The larger node cannot
        // reserve its outbound candidate until the smaller has accepted it.
        core.reserve().map_err(as_status)?;
        let (ready_tx, ready_rx) = oneshot::channel();
        let output = io_output(&core, queues, control(Control::Accepted), ready_rx);
        tokio::spawn(async move {
            let _guard = guard;
            let commit = tokio::select! {
                biased;
                _ = core.life.cancelled() => return,
                commit = time::timeout(HANDSHAKE_TIMEOUT, expect_control(&mut incoming, Control::Commit)) => commit,
            };
            if !matches!(commit, Ok(Ok(()))) || core.notify_rx.lock().unwrap().is_some() {
                return;
            }
            // The output stream always emits Ready before it reads either work
            // queue, including requests initiated here immediately after activate.
            if core.activate().is_err() || ready_tx.send(control(Control::Ready)).is_err() {
                return;
            }
            read_io(&core, incoming).await;
        });
        Ok(Response::new(ok_stream(output)))
    }

    async fn notifications(
        &self,
        request: Request<Streaming<Frame>>,
    ) -> Result<Response<Self::NotificationsStream>, Status> {
        let origin = origin(&request);
        let mut incoming = request.into_inner();
        let (peer, generation) = read_open(&self.0, &mut incoming).await?;
        let slot = self.0.slot(&peer).map_err(as_status)?;
        let core = slot
            .state
            .lock()
            .unwrap()
            .live()
            .filter(|core| core.generation == generation && core.origin == origin)
            .ok_or_else(|| {
                Status::failed_precondition("notifications do not match the work reservation")
            })?;
        let rx = core
            .notify_rx
            .lock()
            .unwrap()
            .take()
            .ok_or_else(|| Status::already_exists("notifications already attached"))?;
        let output = notifications_output(&core, rx, control(Control::Accepted));
        spawn_notifications(&core, incoming);
        Ok(Response::new(ok_stream(output)))
    }
}

pub(super) async fn dial(peer: &WorkPeer, slot: &Arc<Slot>) -> Result<(), WorkError> {
    let hub = &peer.hub;
    let (core, queues, guard) = Core::new(
        hub,
        &peer.id,
        Uuid::new_v4(),
        slot.clone(),
        Origin::Outbound,
    );
    let is_smaller = hub.id < peer.id;
    if is_smaller {
        core.reserve()?;
    }

    let channel = connect(&peer.url, &core.life).await?;
    let mut client = WorkTransportClient::new(channel)
        .max_decoding_message_size(FRAME_LIMIT)
        .max_encoding_message_size(FRAME_LIMIT);
    let open = Frame::from(Body::Open(Open {
        node: hub.id.clone(),
        peer: peer.id.clone(),
        generation: core.generation.as_bytes().to_vec(),
    }));
    let (commit_tx, commit_rx) = oneshot::channel();
    let mut io = client
        .io(io_output(&core, queues, open.clone(), commit_rx))
        .await
        .map_err(from_status)?
        .into_inner();
    expect_control(&mut io, Control::Accepted)
        .await
        .map_err(from_status)?;
    if !is_smaller {
        core.reserve()?;
    }

    let rx = core
        .notify_rx
        .lock()
        .unwrap()
        .take()
        .expect("outbound notifications not yet attached");
    let mut notifications = client
        .notifications(notifications_output(&core, rx, open))
        .await
        .map_err(from_status)?
        .into_inner();
    expect_control(&mut notifications, Control::Accepted)
        .await
        .map_err(from_status)?;
    commit_tx
        .send(control(Control::Commit))
        .map_err(|_| WorkError::Closed)?;
    expect_control(&mut io, Control::Ready)
        .await
        .map_err(from_status)?;
    core.activate()?;
    spawn_notifications(&core, notifications);
    tokio::spawn(async move {
        let _guard = guard;
        // Keep the channel alive for these two streams, but never reuse it to
        // reconnect a generation. Cancellation shuts down its underlying I/O.
        let _client = client;
        read_io(&core, io).await;
    });
    Ok(())
}

fn ok_stream(mut stream: FrameStream) -> StreamOf<Result<Frame, Status>> {
    Box::pin(async_stream::stream! {
        while let Some(item) = std::future::poll_fn(|cx| Pin::new(&mut stream).poll_next(cx)).await {
            yield Ok(item);
        }
    })
}

fn io_output(
    core: &Core,
    mut queues: IoQueues,
    first: Frame,
    committed: oneshot::Receiver<Frame>,
) -> FrameStream {
    let life = core.life.clone();
    let guard = CloseOnDrop::new(core);
    FrameStream(Box::pin(async_stream::stream! {
        let _guard = guard;
        if life.is_cancelled() { return; }
        yield first;
        let commit = tokio::select! {
            biased;
            _ = life.cancelled() => return,
            value = committed => match value { Ok(frame) => frame, Err(_) => return },
        };
        yield commit;
        loop {
            if life.is_cancelled() { return; }
            let frame = tokio::select! {
                frame = queues.replies.recv() => frame,
                frame = queues.requests.recv() => frame,
                _ = time::sleep(HEARTBEAT) => Some(control(Control::Heartbeat)),
                _ = life.cancelled() => return,
            };
            match frame { Some(frame) => yield frame, None => return }
        }
    }))
}

fn notifications_output(
    core: &Core,
    mut queue: mpsc::Receiver<Frame>,
    first: Frame,
) -> FrameStream {
    let life = core.life.clone();
    let guard = CloseOnDrop::new(core);
    FrameStream(Box::pin(async_stream::stream! {
        let _guard = guard;
        if life.is_cancelled() { return; }
        yield first;
        loop {
            tokio::select! {
                biased;
                _ = life.cancelled() => return,
                frame = queue.recv() => match frame { Some(frame) => yield frame, None => return },
            }
        }
    }))
}

fn spawn_notifications(core: &Arc<Core>, mut stream: Streaming<Frame>) {
    let core = core.clone();
    let guard = CloseOnDrop::new(&core);
    tokio::spawn(async move {
        let _guard = guard;
        let connection = WorkConnection(core.clone());
        loop {
            let message = tokio::select! {
                biased;
                _ = core.life.cancelled() => return,
                message = stream.message() => message,
            };
            match message {
                Ok(Some(Frame {
                    body: Some(Body::Notification(payload)),
                })) if payload.len() <= MAX_NOTIFICATION
                    && core.active.load(Ordering::Acquire)
                    && !connection.is_closed() =>
                {
                    core.handler.notification(&connection, payload);
                }
                _ => return,
            }
        }
    });
}

async fn read_io(core: &Arc<Core>, mut stream: Streaming<Frame>) {
    loop {
        let frame = tokio::select! {
            biased;
            _ = core.life.cancelled() => return,
            frame = time::timeout(RECEIVE_IDLE, stream.message()) => frame,
        };
        let Ok(Ok(Some(Frame { body: Some(body) }))) = frame else {
            return;
        };
        match body {
            Body::Control(n) if n == Control::Heartbeat as i32 => {}
            Body::Request(request) if request.id != 0 && request.payload.len() <= MAX_PAYLOAD => {
                if !dispatch(core, request) {
                    return;
                }
            }
            Body::Reply(reply) if reply.id != 0 && reply.payload.len() <= MAX_PAYLOAD => {
                let result = match ReplyCode::try_from(reply.code) {
                    Ok(ReplyCode::Ok) => Ok(reply.payload),
                    Ok(ReplyCode::Busy) => Err(WorkError::Busy),
                    Ok(ReplyCode::Timeout) => Err(WorkError::Timeout),
                    Ok(ReplyCode::PayloadTooLarge) => Err(WorkError::PayloadTooLarge),
                    Err(_) => return,
                };
                if let Some(pending) = core.pending.lock().unwrap().remove(&reply.id) {
                    let _ = pending.send(result);
                }
            }
            _ => return,
        }
    }
}

fn dispatch(core: &Arc<Core>, request: WireRequest) -> bool {
    // Never await a handler or capacity on the I/O reader. An incoming handler
    // can make a reverse request while our reader continues to demux replies.
    let Ok(permit) = core.incoming.clone().try_acquire_owned() else {
        return core.reply(Reply {
            id: request.id,
            payload: vec![],
            code: ReplyCode::Busy as i32,
        });
    };
    let core = core.clone();
    let guard = CloseOnDrop::new(&core);
    tokio::spawn(async move {
        let _permit = permit;
        let connection = WorkConnection(core.clone());
        let result = tokio::select! {
            biased;
            _ = connection.closed() => return,
            result = time::timeout(REQUEST_TIMEOUT, core.handler.request(connection.clone(), request.payload)) => result,
        };
        let (code, payload) = match result {
            Ok(payload) if payload.len() <= MAX_PAYLOAD => (ReplyCode::Ok, payload),
            Ok(_) => (ReplyCode::PayloadTooLarge, vec![]),
            Err(_) => (ReplyCode::Timeout, vec![]),
        };
        core.reply(Reply {
            id: request.id,
            payload,
            code: code as i32,
        });
        guard.disarm();
    });
    true
}

async fn connect(url: &str, life: &CancellationToken) -> Result<Channel, WorkError> {
    let endpoint = Endpoint::from_shared(url.to_owned()).map_err(|_| WorkError::InvalidEndpoint)?;
    let uri = endpoint.uri();
    if uri.scheme_str() != Some("http") || uri.path() != "/" || uri.query().is_some() {
        return Err(WorkError::InvalidEndpoint);
    }
    let host = uri
        .host()
        .ok_or(WorkError::InvalidEndpoint)?
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_owned();
    let port = uri.port_u16().unwrap_or(80);
    let life = life.clone();
    let used = AtomicBool::new(false);
    // A tonic Channel normally reconnects in the background. Make the
    // connector single-use so both RPCs must ride the very same TCP socket.
    let connector = tower::service_fn(move |_| {
        let fresh = !used.swap(true, Ordering::AcqRel);
        let host = host.clone();
        let life = life.clone();
        async move {
            if !fresh {
                return Err(io::Error::new(
                    io::ErrorKind::NotConnected,
                    "work socket already used",
                ));
            }
            let tcp = TcpStream::connect((host.as_str(), port)).await?;
            tcp.set_nodelay(true)?;
            Ok(TokioIo::new(SessionIo {
                tcp,
                closed: Some(Box::pin(life.cancelled_owned())),
            }))
        }
    });
    endpoint
        .buffer_size(4)
        .http2_keep_alive_interval(HEARTBEAT)
        .keep_alive_timeout(HEARTBEAT)
        .keep_alive_while_idle(true)
        .connect_with_connector(connector)
        .await
        .map_err(|e| WorkError::Transport(e.to_string()))
}

// Wakes hyper and breaks the client socket even when HTTP/2 flow control has
// stopped polling one of our request bodies. This channel is owned only by JR;
// the server side does not tear down the shared tonic listener or other RPCs.
struct SessionIo {
    tcp: TcpStream,
    closed: Option<Pin<Box<dyn Future<Output = ()> + Send + Sync>>>,
}

impl SessionIo {
    fn check(&mut self, cx: &mut Context<'_>) -> io::Result<()> {
        if let Some(closed) = &mut self.closed {
            if closed.as_mut().poll(cx).is_pending() {
                return Ok(());
            }
            self.closed = None;
        }
        Err(io::Error::new(
            io::ErrorKind::ConnectionAborted,
            "work generation closed",
        ))
    }
}

impl AsyncRead for SessionIo {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        self.check(cx)?;
        Pin::new(&mut self.tcp).poll_read(cx, buf)
    }
}

impl AsyncWrite for SessionIo {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.check(cx)?;
        Pin::new(&mut self.tcp).poll_write(cx, buf)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.check(cx)?;
        Pin::new(&mut self.tcp).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.tcp).poll_shutdown(cx)
    }
}
