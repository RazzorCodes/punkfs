//! Bounded opaque work RPCs in both directions, with a separate notification stream.
//!
//! Work listens on the application's tonic server. Endpoints use plain HTTP/2;
//! node IDs are rendezvous labels, not authentication. Use a trusted network.
//! Local notifications can be rejected on backpressure, and successful enqueue
//! is not a delivery acknowledgement. Requests are never replayed: a timeout or
//! disconnect does not imply that the peer did not execute the request.

mod transport;

use std::{
    collections::HashMap,
    fmt,
    sync::{
        Arc, Mutex, OnceLock, Weak,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    sync::{Notify, Semaphore, mpsc, oneshot},
    time,
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

pub use transport::WorkService;
use transport::{Body, Frame, Reply, WireRequest};

/// Maximum request or response payload in bytes.
pub const MAX_PAYLOAD: usize = 4 * 1024 * 1024;
/// Maximum notification payload in bytes.
pub const MAX_NOTIFICATION: usize = 64 * 1024;
const MAX_ID: usize = 256;
const MAX_PEERS: usize = 1024;
const IO_QUEUE: usize = 8;
const NOTIFY_QUEUE: usize = 16;
const IN_FLIGHT: usize = 16;
const ACQUIRE_TIMEOUT: Duration = Duration::from_secs(12);
const DIAL_TIMEOUT: Duration = Duration::from_secs(10);
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(4);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WorkError {
    Closed,
    Busy,
    Timeout,
    PayloadTooLarge,
    InvalidPeer,
    InvalidEndpoint,
    Transport(String),
}

impl fmt::Display for WorkError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Closed => f.write_str("work connection closed"),
            Self::Busy => f.write_str("work capacity exhausted"),
            Self::Timeout => f.write_str("work deadline exceeded"),
            Self::PayloadTooLarge => f.write_str("work payload exceeds its size limit"),
            Self::InvalidPeer => f.write_str("invalid work peer ID"),
            Self::InvalidEndpoint => f.write_str("invalid work endpoint (expected an HTTP URL)"),
            Self::Transport(e) => write!(f, "work transport: {e}"),
        }
    }
}

impl std::error::Error for WorkError {}

#[tonic::async_trait]
pub trait Handler: Send + Sync + 'static {
    /// Runs independently of the I/O reader and is cancelled on loss or timeout.
    /// When publishing application handles, check `connection.is_closed()` under
    /// the same application lock used by `disconnected`, and tag them by generation.
    async fn request(&self, connection: WorkConnection, payload: Vec<u8>) -> Vec<u8>;
    /// Runs on the connection's notification reader; must not block.
    fn notification(&self, connection: &WorkConnection, payload: Vec<u8>);
    /// Called once per locally active generation after its closed state is set.
    /// A replacement may already exist; scope cleanup to the given generation.
    /// Runs on the Tokio runtime and must not block.
    fn disconnected(&self, peer: &str, generation: Uuid);
}

pub struct WorkHub {
    id: String,
    handler: Arc<dyn Handler>,
    stop: CancellationToken,
    peers: Mutex<HashMap<String, Weak<Slot>>>,
    openings: Semaphore,
}

impl WorkHub {
    pub fn new(local_id: &str, handler: Arc<dyn Handler>) -> Arc<Self> {
        Arc::new(Self {
            id: local_id.into(),
            handler,
            stop: CancellationToken::new(),
            peers: Mutex::new(HashMap::new()),
            openings: Semaphore::new(64),
        })
    }

    /// Add this to the same tonic 0.14 router as the application's services.
    pub fn service(self: &Arc<Self>) -> WorkService {
        transport::service(self.clone())
    }

    pub fn peer(self: &Arc<Self>, id: &str, url: &str) -> WorkPeer {
        WorkPeer {
            hub: self.clone(),
            id: id.into(),
            url: url.into(),
        }
    }

    /// Permanently stop this hub and mark existing handles closed. Disconnect
    /// callbacks run on the Tokio runtime; this does not stop the tonic server.
    pub fn shutdown(&self) {
        self.stop.cancel();
    }

    fn valid_peer(&self, id: &str) -> bool {
        !id.is_empty()
            && id.len() <= MAX_ID
            && id != self.id
            && !self.id.is_empty()
            && self.id.len() <= MAX_ID
    }

    fn slot(&self, id: &str) -> Result<Arc<Slot>, WorkError> {
        if self.stop.is_cancelled() {
            return Err(WorkError::Closed);
        }
        if !self.valid_peer(id) {
            return Err(WorkError::InvalidPeer);
        }
        let mut peers = self.peers.lock().unwrap();
        if let Some(slot) = peers.get(id).and_then(Weak::upgrade) {
            return Ok(slot);
        }
        if peers.len() >= MAX_PEERS {
            peers.retain(|_, slot| slot.strong_count() > 0);
            if peers.len() >= MAX_PEERS {
                return Err(WorkError::Busy);
            }
        }
        let slot = Arc::new(Slot::default());
        peers.insert(id.into(), Arc::downgrade(&slot));
        Ok(slot)
    }
}

impl Drop for WorkHub {
    fn drop(&mut self) {
        self.shutdown();
    }
}

#[derive(Clone)]
pub struct WorkPeer {
    hub: Arc<WorkHub>,
    id: String,
    url: String,
}

#[derive(Default)]
struct Slot {
    state: Mutex<SlotState>,
    changed: Notify,
}

#[derive(Default)]
struct SlotState {
    candidate: Weak<Core>,
    dial: Option<Arc<Dial>>,
}

type Dial = OnceLock<Result<(), WorkError>>;

impl SlotState {
    fn live(&self) -> Option<Arc<Core>> {
        self.candidate
            .upgrade()
            .filter(|core| !core.life.is_cancelled())
    }
}

impl WorkPeer {
    /// Get the current generation, or establish one. Concurrent local callers
    /// share an attempt; dropping a caller does not abort everyone else's dial.
    pub async fn work(&self) -> Result<WorkConnection, WorkError> {
        let slot = self.hub.slot(&self.id)?;
        let mut dial: Option<Arc<Dial>> = None;
        let acquire = async {
            loop {
                let changed = slot.changed.notified();
                tokio::pin!(changed);
                changed.as_mut().enable();
                {
                    let mut state = slot.state.lock().unwrap();
                    if self.hub.stop.is_cancelled() {
                        return Err(WorkError::Closed);
                    }
                    let candidate = state.live();
                    if let Some(core) = &candidate {
                        if core.active.load(Ordering::Acquire) {
                            return Ok(WorkConnection(core.clone()));
                        }
                    } else if let Some(result) = dial.as_deref().and_then(Dial::get) {
                        return result.clone().and(Err(WorkError::Closed));
                    }
                    if dial.is_none() {
                        if let Some(running) = &state.dial {
                            dial = Some(running.clone());
                        } else if candidate.is_none() {
                            let running = Arc::new(Dial::new());
                            state.dial = Some(running.clone());
                            dial = Some(running.clone());
                            tokio::spawn(self.clone().dial(slot.clone(), running));
                        }
                    }
                }
                changed.await;
            }
        };
        tokio::select! {
            biased;
            _ = self.hub.stop.cancelled() => Err(WorkError::Closed),
            result = time::timeout(ACQUIRE_TIMEOUT, acquire) => result.unwrap_or(Err(WorkError::Timeout)),
        }
    }

    async fn dial(self, slot: Arc<Slot>, dial: Arc<Dial>) {
        let run = async {
            loop {
                let changed = slot.changed.notified();
                tokio::pin!(changed);
                changed.as_mut().enable();
                let candidate = slot.state.lock().unwrap().live();
                if let Some(core) = candidate {
                    if core.active.load(Ordering::Acquire) {
                        return Ok(());
                    }
                    changed.await;
                    continue;
                }
                match time::timeout(HANDSHAKE_TIMEOUT, transport::dial(&self, &slot)).await {
                    // Only retry rendezvous, never work requests. Allow the
                    // winner to finish without opening sockets in a tight loop.
                    Ok(Err(WorkError::Busy)) => time::sleep(Duration::from_millis(200)).await,
                    Ok(result) => return result,
                    Err(_) => return Err(WorkError::Timeout),
                }
            }
        };
        let result = tokio::select! {
            biased;
            _ = self.hub.stop.cancelled() => Err(WorkError::Closed),
            result = time::timeout(DIAL_TIMEOUT, run) => result.unwrap_or(Err(WorkError::Timeout)),
        };
        let mut state = slot.state.lock().unwrap();
        let _ = dial.set(result);
        state.dial = None;
        slot.changed.notify_waiters();
    }
}

/// An opaque handle to exactly one generation; it does not reconnect.
#[derive(Clone)]
pub struct WorkConnection(Arc<Core>);

impl fmt::Debug for WorkConnection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WorkConnection")
            .field("peer_id", &self.peer_id())
            .field("generation", &self.generation())
            .field("closed", &self.is_closed())
            .finish()
    }
}

impl WorkConnection {
    pub fn peer_id(&self) -> &str {
        &self.0.peer
    }
    pub fn generation(&self) -> Uuid {
        self.0.generation
    }
    pub fn is_closed(&self) -> bool {
        self.0.life.is_cancelled()
    }
    pub async fn closed(&self) {
        self.0.life.cancelled().await;
    }

    /// Send once, then wait for that request's reply. Dropping the future only
    /// stops waiting locally; it cannot undo work on the remote endpoint.
    pub async fn request(&self, payload: Vec<u8>) -> Result<Vec<u8>, WorkError> {
        if self.is_closed() {
            return Err(WorkError::Closed);
        }
        if payload.len() > MAX_PAYLOAD {
            return Err(WorkError::PayloadTooLarge);
        }
        let core = &self.0;
        let _permit = core.outgoing.try_acquire().map_err(|_| WorkError::Busy)?;
        let id = core
            .next_id
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
            .map_err(|_| WorkError::Closed)?;
        let (tx, rx) = oneshot::channel();
        core.pending.lock().unwrap().insert(id, tx);
        let _pending = Pending(core, id);
        if self.is_closed() {
            return Err(WorkError::Closed);
        }
        core.requests
            .try_send(Frame::from(Body::Request(WireRequest { id, payload })))
            .map_err(queue_error)?;
        tokio::select! {
            biased;
            _ = self.closed() => Err(WorkError::Closed),
            reply = time::timeout(REQUEST_TIMEOUT, rx) => match reply {
                Ok(Ok(result)) => result,
                Ok(Err(_)) => Err(WorkError::Closed),
                Err(_) => Err(WorkError::Timeout),
            },
        }
    }

    /// Enqueue a best-effort notification without waiting for network I/O.
    pub fn notify(&self, payload: Vec<u8>) -> Result<(), WorkError> {
        if self.is_closed() {
            return Err(WorkError::Closed);
        }
        if payload.len() > MAX_NOTIFICATION {
            return Err(WorkError::PayloadTooLarge);
        }
        self.0
            .notifications
            .try_send(Frame::from(Body::Notification(payload)))
            .map_err(queue_error)
    }
}

fn queue_error<T>(err: mpsc::error::TrySendError<T>) -> WorkError {
    match err {
        mpsc::error::TrySendError::Full(_) => WorkError::Busy,
        mpsc::error::TrySendError::Closed(_) => WorkError::Closed,
    }
}

struct Pending<'a>(&'a Core, u64);

impl Drop for Pending<'_> {
    fn drop(&mut self) {
        self.0.pending.lock().unwrap().remove(&self.1);
    }
}

type PendingReply = oneshot::Sender<Result<Vec<u8>, WorkError>>;

struct Core {
    peer: String,
    generation: Uuid,
    slot: Arc<Slot>,
    handler: Arc<dyn Handler>,
    life: CancellationToken,
    active: AtomicBool,
    origin: transport::Origin,
    next_id: AtomicU64,
    pending: Mutex<HashMap<u64, PendingReply>>,
    outgoing: Semaphore,
    incoming: Arc<Semaphore>,
    requests: mpsc::Sender<Frame>,
    replies: mpsc::Sender<Frame>,
    notifications: mpsc::Sender<Frame>,
    notify_rx: Mutex<Option<mpsc::Receiver<Frame>>>,
}

struct IoQueues {
    requests: mpsc::Receiver<Frame>,
    replies: mpsc::Receiver<Frame>,
}

impl Core {
    fn new(
        hub: &WorkHub,
        peer: &str,
        generation: Uuid,
        slot: Arc<Slot>,
        origin: transport::Origin,
    ) -> (Arc<Self>, IoQueues, CloseOnDrop) {
        let (requests, req_rx) = mpsc::channel(IO_QUEUE);
        // Enough room for one full burst of replies to the peer's in-flight
        // requests, even if its HTTP/2 send window is temporarily exhausted.
        let (replies, rep_rx) = mpsc::channel(IN_FLIGHT);
        let (notifications, notify_rx) = mpsc::channel(NOTIFY_QUEUE);
        let core = Arc::new(Self {
            peer: peer.into(),
            generation,
            slot,
            handler: hub.handler.clone(),
            life: hub.stop.child_token(),
            active: AtomicBool::new(false),
            origin,
            next_id: AtomicU64::new(1),
            pending: Mutex::new(HashMap::new()),
            outgoing: Semaphore::new(IN_FLIGHT),
            incoming: Arc::new(Semaphore::new(IN_FLIGHT)),
            requests,
            replies,
            notifications,
            notify_rx: Mutex::new(Some(notify_rx)),
        });
        // This is the only task that publishes a disconnect event. The slot
        // lock fences it against activation, even when shutdown races commit.
        let watcher = core.clone();
        tokio::spawn(async move {
            watcher.life.cancelled().await;
            let was_active = {
                let mut state = watcher.slot.state.lock().unwrap();
                if state.candidate.as_ptr() == Arc::as_ptr(&watcher) {
                    state.candidate = Weak::new();
                }
                watcher.active.load(Ordering::Acquire)
            };
            watcher.slot.changed.notify_waiters();
            if was_active {
                watcher
                    .handler
                    .disconnected(&watcher.peer, watcher.generation);
            }
        });
        let guard = CloseOnDrop::new(&core);
        (
            core,
            IoQueues {
                requests: req_rx,
                replies: rep_rx,
            },
            guard,
        )
    }

    fn reserve(self: &Arc<Self>) -> Result<(), WorkError> {
        let mut state = self.slot.state.lock().unwrap();
        if self.life.is_cancelled() {
            return Err(WorkError::Closed);
        }
        if state.live().is_some() {
            return Err(WorkError::Busy);
        }
        state.candidate = Arc::downgrade(self);
        self.slot.changed.notify_waiters();
        Ok(())
    }

    fn activate(self: &Arc<Self>) -> Result<(), WorkError> {
        let state = self.slot.state.lock().unwrap();
        if self.life.is_cancelled() || state.candidate.as_ptr() != Arc::as_ptr(self) {
            return Err(WorkError::Closed);
        }
        self.active.store(true, Ordering::Release);
        self.slot.changed.notify_waiters();
        Ok(())
    }

    fn reply(&self, reply: Reply) -> bool {
        match self.replies.try_send(Frame::from(Body::Reply(reply))) {
            Ok(()) => true,
            Err(_) => {
                self.life.cancel();
                false
            }
        }
    }
}

struct CloseOnDrop(Option<CancellationToken>);

impl CloseOnDrop {
    fn new(core: &Core) -> Self {
        Self(Some(core.life.clone()))
    }
    fn disarm(mut self) {
        self.0.take();
    }
}

impl Drop for CloseOnDrop {
    fn drop(&mut self) {
        if let Some(life) = &self.0 {
            life.cancel();
        }
    }
}
