//! LAN peer lifecycle. The application supplies typed settings, application
//! messages and a handler. Neither config files nor filesystem objects live here.
use super::{
    Bus, Connector, Lane, Message, Outcome, Peer, PeerClock, Publication,
    discovery::{AvahiSettings, Discovery, DiscoveryEvent},
    tcp::{self, Incoming},
};
use std::{
    collections::{HashMap, HashSet},
    future::Future,
    io,
    net::SocketAddr,
    pin::Pin,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{Semaphore, mpsc, watch},
    time::{sleep, timeout},
};
use tokio_stream::wrappers::ReceiverStream;
use uuid::Uuid;
const DEADLINE: Duration = Duration::from_secs(3);
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Endpoint {
    host: String,
    port: u16,
}
impl Endpoint {
    pub fn new(host: impl Into<String>, port: u16) -> Self {
        Self {
            host: host.into(),
            port,
        }
    }
    pub fn url(&self) -> String {
        if self.host.contains(':') {
            format!("http://[{}]:{}", self.host, self.port)
        } else {
            format!("http://{}:{}", self.host, self.port)
        }
    }
}
#[derive(Clone)]
pub struct StaticPeer {
    pub id: String,
    pub endpoint: Endpoint,
    pub allow_alias: bool,
}
pub struct MeshSettings {
    pub local: Peer,
    pub listen: SocketAddr,
    pub enrollment_kind: String,
    pub static_peers: Vec<StaticPeer>,
    pub known_ids: HashSet<String>,
    pub discovery: Option<AvahiSettings>,
}
/// Registration commits the verified application route before the mesh exposes
/// the peer. This short hook must not re-enter the mesh. Incoming messages are
/// awaited serially per peer, never dispatched to an unbounded task queue.
pub trait MeshHandler: Send + Sync + 'static {
    fn registered(&self, id: &str, url: &str, replaced_alias: Option<&str>) -> io::Result<()>;
    fn disconnected(&self, id: &str);
    fn enrollment_failed(&self, _outbound_peer: Option<&str>) {}
    fn discovery(&self, event: DiscoveryEvent);
    fn incoming<'a>(
        &'a self,
        id: &'a str,
        frame: Incoming,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>>;
}
/// A managed remote peer. Addressed messages use the control route; work
/// resolves the shared work connection without exposing its endpoint or lanes.
#[cfg(feature = "jackrabbit-work")]
#[derive(Clone)]
pub struct RemotePeer {
    mesh: Arc<Mesh>,
    id: String,
}
#[cfg(feature = "jackrabbit-work")]
impl RemotePeer {
    pub fn id(&self) -> &str {
        &self.id
    }

    /// Address this message to this peer, overriding any existing peer label.
    pub fn send(&self, message: Message) -> Publication {
        self.mesh.publish(message.with_label("peer_id", &self.id))
    }

    /// Obtain the current work generation. Existing connections remain bound to
    /// their generation even if this peer is later re-enrolled.
    pub async fn work(&self) -> Result<super::work::WorkConnection, super::work::WorkError> {
        let peer = {
            let state = self.mesh.state.lock().unwrap();
            let session = state
                .live
                .get(&self.id)
                .ok_or(super::work::WorkError::Closed)?;
            self.mesh
                .work
                .get()
                .ok_or(super::work::WorkError::Closed)?
                .peer(&self.id, &session.url)
        };
        peer.work().await
    }
}

struct Session {
    token: Uuid,
    preferred: bool,
    url: String,
    retire: watch::Sender<bool>,
}
#[derive(Default)]
struct State {
    bus: Bus,
    live: HashMap<String, Session>,
    statics: HashMap<String, StaticPeer>,
    discovered: HashMap<String, Endpoint>,
    observed: HashSet<String>,
}
impl State {
    fn endpoint(&self, id: &str) -> Option<&Endpoint> {
        self.discovered
            .get(id)
            .or_else(|| self.statics.get(id).map(|p| &p.endpoint))
    }
    fn candidates(&self) -> HashMap<String, Endpoint> {
        let mut all: HashMap<_, _> = self
            .statics
            .iter()
            .map(|(id, p)| (id.clone(), p.endpoint.clone()))
            .collect();
        all.extend(self.discovered.clone());
        all
    }
}
pub struct Mesh {
    local: Peer,
    listen: SocketAddr,
    kind: String,
    clock: PeerClock,
    state: Mutex<State>,
    handler: Arc<dyn MeshHandler>,
    stop: watch::Sender<bool>,
    discovery: Mutex<Option<Discovery>>,
    #[cfg(feature = "jackrabbit-work")]
    work: std::sync::OnceLock<Arc<super::work::WorkHub>>,
}
impl Mesh {
    pub fn new(
        settings: MeshSettings,
        clock: PeerClock,
        handler: Arc<dyn MeshHandler>,
    ) -> io::Result<Arc<Self>> {
        let mut s = State {
            observed: settings.known_ids.clone(),
            ..State::default()
        };
        for p in settings.static_peers {
            if p.id.is_empty()
                || p.id == settings.local.id
                || p.endpoint.port == 0
                || p.endpoint.host.is_empty()
                || s.statics.insert(p.id.clone(), p).is_some()
            {
                return Err(io::Error::other("invalid or duplicate static peer"));
            }
        }
        let mesh = Arc::new(Self {
            local: settings.local,
            listen: settings.listen,
            kind: settings.enrollment_kind,
            clock,
            state: Mutex::new(s),
            handler,
            stop: watch::channel(false).0,
            discovery: Mutex::default(),
            #[cfg(feature = "jackrabbit-work")]
            work: Default::default(),
        });
        if let Some(cfg) = settings.discovery {
            let weak = Arc::downgrade(&mesh);
            let worker = Discovery::start(
                mesh.local.id.clone(),
                mesh.listen,
                cfg,
                settings.known_ids.into_iter().collect(),
                Arc::new(move |event| {
                    if let Some(m) = weak.upgrade() {
                        m.discovered(event);
                    }
                }),
            );
            *mesh.discovery.lock().unwrap() = Some(worker);
        }
        Ok(mesh)
    }
    /// Construct a managed mesh with its work endpoint. Both facilities share
    /// the local identity and lifecycle; callers mount `work_service` alongside
    /// their own tonic services on `serve`.
    #[cfg(feature = "jackrabbit-work")]
    pub fn new_with_work(
        settings: MeshSettings,
        clock: PeerClock,
        handler: Arc<dyn MeshHandler>,
        work_handler: Arc<dyn super::work::Handler>,
    ) -> io::Result<Arc<Self>> {
        let hub = super::work::WorkHub::new(&settings.local.id, work_handler);
        let mesh = Self::new(settings, clock, handler)?;
        mesh.attach_work(hub)?;
        Ok(mesh)
    }
    fn discovered(&self, event: DiscoveryEvent) {
        {
            let mut s = self.state.lock().unwrap();
            match &event {
                DiscoveryEvent::Found { peer_id, endpoint } => {
                    s.discovered.insert(peer_id.clone(), endpoint.clone());
                }
                DiscoveryEvent::Withdrawn { peer_id, endpoint }
                    if s.discovered.get(peer_id) == Some(endpoint) =>
                {
                    s.discovered.remove(peer_id);
                }
                DiscoveryEvent::KnownPeerNotFoundYet { peer_id }
                    if s.live.contains_key(peer_id) =>
                {
                    return;
                }
                _ => (),
            }
        }
        self.handler.discovery(event);
    }
    pub fn message(&self, kind: &str, etag: &str, data: Vec<u8>) -> Message {
        self.clock.message(kind, etag, data)
    }
    pub fn publish(&self, msg: Message) -> Publication {
        self.state.lock().unwrap().bus.publish(msg)
    }
    pub fn publish_if_online(
        &self,
        required: &HashSet<String>,
        msg: Message,
    ) -> Option<Publication> {
        let s = self.state.lock().unwrap();
        required
            .iter()
            .all(|id| s.live.contains_key(id))
            .then(|| s.bus.publish(msg))
    }
    /// Snapshot of currently enrolled peer IDs and their current endpoint URLs.
    pub fn live_peers(&self) -> HashMap<String, String> {
        self.state
            .lock()
            .unwrap()
            .live
            .iter()
            .map(|(id, session)| (id.clone(), session.url.clone()))
            .collect()
    }
    pub fn known_peers(&self) -> HashSet<String> {
        let s = self.state.lock().unwrap();
        s.statics
            .keys()
            .chain(s.discovered.keys())
            .chain(s.observed.iter())
            .cloned()
            .collect()
    }
    pub fn reachable(&self, id: &str, url: &str) -> bool {
        self.state
            .lock()
            .unwrap()
            .live
            .get(id)
            .is_some_and(|p| p.url == url)
    }
    #[cfg(feature = "jackrabbit-work")]
    pub fn attach_work(&self, hub: Arc<super::work::WorkHub>) -> io::Result<()> {
        self.work
            .set(hub)
            .map_err(|_| io::Error::other("work hub already installed"))
    }
    /// Only enrolled peers can be selected. The opaque peer resolves the
    /// current route for each operation, rather than exposing transport lanes.
    #[cfg(feature = "jackrabbit-work")]
    pub fn peer(self: &Arc<Self>, id: &str) -> Option<RemotePeer> {
        let s = self.state.lock().unwrap();
        self.work.get()?;
        s.live.get(id)?;
        Some(RemotePeer {
            mesh: self.clone(),
            id: id.to_owned(),
        })
    }
    /// The mountable work service for a managed mesh.
    #[cfg(feature = "jackrabbit-work")]
    pub fn work_service(&self) -> io::Result<super::work::WorkService> {
        self.work
            .get()
            .map(|hub| hub.service())
            .ok_or_else(|| io::Error::other("work hub not installed"))
    }
    /// Begin stopping discovery and control sessions while existing work
    /// connections drain. Call `shutdown` to close those connections afterwards.
    pub fn quiesce(&self) {
        self.stop.send_replace(true);
        if let Some(worker) = self.discovery.lock().unwrap().as_ref() {
            worker.stop();
        }
    }
    /// Stop and join the discovery worker. This can block while an Avahi
    /// request or browse finishes; call it outside an asynchronous worker.
    pub fn join_discovery(&self) {
        let worker = self.discovery.lock().unwrap().take();
        drop(worker);
    }
    pub fn shutdown(&self) {
        self.quiesce();
        #[cfg(feature = "jackrabbit-work")]
        if let Some(work) = self.work.get() {
            work.shutdown();
        }
    }
    /// Accept one LAN port. HTTP/2 belongs to the application's tonic router
    /// (including the generic work service); length-prefixed hellos are control.
    pub fn serve(self: &Arc<Self>, listener: TcpListener) -> ReceiverStream<io::Result<TcpStream>> {
        let mesh = self.clone();
        let (tx, rx) = mpsc::channel(32);
        tokio::spawn(self.clone().dial());
        tokio::spawn(async move {
            let permits = Arc::new(Semaphore::new(128));
            let mut stop = mesh.stop.subscribe();
            while !*stop.borrow() {
                let accepted = tokio::select! {v=listener.accept()=>v,_=stop.changed()=>break};
                let (stream, _) = match accepted {
                    Ok(v) => v,
                    Err(e) => {
                        let _ = tx.send(Err(e)).await;
                        break;
                    }
                };
                let Ok(permit) = permits.clone().try_acquire_owned() else {
                    continue;
                };
                let mesh = mesh.clone();
                let tx = tx.clone();
                tokio::spawn(async move {
                    let _permit = permit;
                    let mut first = [0];
                    if matches!(timeout(DEADLINE, stream.peek(&mut first)).await, Ok(Ok(1))) {
                        match first[0] {
                            b'P' => {
                                let _ = tx.send(Ok(stream)).await;
                            }
                            0 => {
                                if mesh.session(stream, None).await.is_err() {
                                    mesh.handler.enrollment_failed(None);
                                }
                            }
                            _ => (),
                        }
                    }
                });
            }
        });
        ReceiverStream::new(rx)
    }
    async fn dial(self: Arc<Self>) {
        let mut stop = self.stop.subscribe();
        let mut workers = HashMap::<(String, Endpoint), tokio::task::JoinHandle<()>>::new();
        while !*stop.borrow() {
            workers.retain(|_, t| !t.is_finished());
            let candidates = self.state.lock().unwrap().candidates();
            for (id, ep) in candidates {
                if self.reachable(&id, &ep.url()) || workers.contains_key(&(id.clone(), ep.clone()))
                {
                    continue;
                }
                let m = self.clone();
                workers.insert(
                    (id.clone(), ep.clone()),
                    tokio::spawn(async move {
                        if let Ok(Ok(stream)) =
                            timeout(DEADLINE, TcpStream::connect((ep.host.as_str(), ep.port))).await
                        {
                            if m.session(stream, Some((id.clone(), ep))).await.is_err() {
                                m.handler.enrollment_failed(Some(&id));
                            }
                        }
                    }),
                );
            }
            tokio::select! {_=sleep(Duration::from_millis(250))=>(),_=stop.changed()=>break}
        }
    }
    async fn session(
        &self,
        stream: TcpStream,
        expected: Option<(String, Endpoint)>,
    ) -> io::Result<()> {
        let source = stream.peer_addr()?.ip();
        let (tx, mut rx) = mpsc::channel(32);
        let (peer, mut conn) = tcp::open_matching(
            stream,
            &self.local,
            |id| {
                expected.as_ref().is_none_or(|(e, _)| {
                    let s = self.state.lock().unwrap();
                    id == e
                        || (s.statics.get(e).is_some_and(|p| p.allow_alias)
                            && !s.observed.contains(e))
                })
            },
            tx,
            DEADLINE,
        )
        .await?;
        let id = peer.id.clone();
        let intro = self
            .clock
            .message(&self.kind, "1", self.listen.port().to_be_bytes().to_vec())
            .with_label("peer_id", &id);
        if timeout(DEADLINE, conn.deliver(Arc::new(intro))).await? != Outcome::Admitted {
            return Err(io::Error::other("enrollment not admitted"));
        }
        let Some(Incoming::Delivery { message, .. }) = timeout(DEADLINE, rx.recv()).await? else {
            return Err(io::Error::other("missing enrollment"));
        };
        let port = u16::from_be_bytes(
            message
                .payload
                .as_slice()
                .try_into()
                .map_err(|_| io::Error::other("bad enrollment"))?,
        );
        if message.kind != self.kind || port == 0 {
            return Err(io::Error::other("bad enrollment"));
        }
        let closed = conn.closed();
        let generation = Uuid::new_v4();
        let preferred = expected.is_some() == (self.local.id < id);
        let (retire, mut retired) = watch::channel(false);
        {
            let mut s = self.state.lock().unwrap();
            let mut alias = None;
            if let Some((name, ep)) = &expected {
                if s.endpoint(name) != Some(ep) {
                    return Ok(());
                }
                if name != &id {
                    if s.observed.contains(name) || s.endpoint(&id).is_some_and(|v| v != ep) {
                        return Ok(());
                    }
                    alias = Some(name.as_str());
                }
            }
            let endpoint = expected
                .as_ref()
                .map(|(_, ep)| ep.clone())
                .or_else(|| s.endpoint(&id).cloned())
                .unwrap_or_else(|| Endpoint::new(source.to_string(), port));
            let url = endpoint.url();
            let already = s
                .live
                .get(&id)
                .is_some_and(|p| p.url == url && (p.preferred || !preferred));
            if already && alias.is_none() {
                return Ok(());
            }
            self.handler.registered(&id, &url, alias)?;
            if let Some(name) = alias {
                s.statics.remove(name);
                s.statics.insert(
                    id.clone(),
                    StaticPeer {
                        id: id.clone(),
                        endpoint,
                        allow_alias: false,
                    },
                );
            }
            s.observed.insert(id.clone());
            if already {
                return Ok(());
            }
            s.bus.enroll(peer, Lane::new(conn, 32, DEADLINE));
            if let Some(old) = s.live.insert(
                id.clone(),
                Session {
                    token: generation,
                    url,
                    preferred,
                    retire,
                },
            ) {
                old.retire.send_replace(true);
            }
        }
        let mut stop = self.stop.subscribe();
        if !*stop.borrow() {
            tokio::select! {_=closed=>(),_=retired.changed()=>(),_=stop.changed()=>(),_=async{while let Some(frame)=rx.recv().await{self.handler.incoming(&id,frame).await;}}=>()}
        }
        let mut s = self.state.lock().unwrap();
        if s.live.get(&id).is_some_and(|p| p.token == generation) {
            s.live.remove(&id);
            s.bus.leave(&id);
            drop(s);
            self.handler.disconnected(&id);
        }
        Ok(())
    }
}
