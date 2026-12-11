//! Peer control only. Directory listings and all file data use PunkFs gRPC.
use super::enrollment::{self, Found, Peers};
use crate::{
    core::backing::Backing,
    fleet::peer,
    store::{Store, StoreError},
    telemetry::{OperationContext, Severity},
};
use jackrabbit::{
    Bus, Connector, Lane, Message, Outcome, Peer, PeerClock,
    tcp::{self, Incoming},
};
use std::{
    collections::{HashMap, HashSet},
    io,
    net::SocketAddr,
    path::Path,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{Semaphore, mpsc},
    time::{sleep, timeout},
};
use tokio_stream::wrappers::ReceiverStream;

const ASK: &str = "punkfs.exists";
const UPDATE: &str = "punkfs.update";
const ENROLL: &str = "punkfs.enroll";
const DEADLINE: Duration = Duration::from_secs(3);
struct Session {
    token: uuid::Uuid,
    preferred: bool,
    url: String,
}
type Answers = Mutex<HashMap<String, mpsc::Sender<(String, bool)>>>;
pub(crate) struct Mesh {
    local: Peer,
    clock: PeerClock,
    listen: SocketAddr,
    peers: Peers,
    manual_aliases: HashSet<String>,
    found: Found,
    store: Weak<Store>,
    backing: Arc<Backing>,
    routes: Mutex<(Bus, HashMap<String, Session>)>,
    claims: Mutex<HashSet<String>>,
    answers: Answers,
}
impl Mesh {
    pub fn new(
        listen: SocketAddr,
        state: &Path,
        peers: Peers,
        found: Found,
        backing: Arc<Backing>,
        store: &Arc<Store>,
    ) -> io::Result<Arc<Self>> {
        // Only first-time static entries may be nicknames. Never substitute an
        // advertised identity for a previously verified or discovered peer.
        let known = store.peer_ids().map_err(io::Error::other)?;
        let manual_aliases = peers
            .read()
            .unwrap()
            .keys()
            .filter(|id| !known.contains(id))
            .cloned()
            .collect();
        Ok(Arc::new(Self {
            manual_aliases,
            local: Peer::new(backing.node_id(), [ENROLL, ASK, UPDATE]),
            clock: PeerClock::open(state)?,
            listen,
            peers,
            found,
            store: Arc::downgrade(store),
            backing,
            routes: Default::default(),
            claims: Default::default(),
            answers: Default::default(),
        }))
    }
    fn event(
        &self,
        ctx: &OperationContext,
        op: &str,
        msg: &str,
        id: Option<&str>,
        severity: Severity,
    ) {
        peer::log(ctx, severity, op, msg, &self.local.id, id);
    }
    fn message(&self, ctx: &OperationContext, kind: &str, data: Vec<u8>) -> Message {
        self.clock
            .message(kind, "1", data)
            .with_label("operation", ctx.id().to_string())
    }
    /// One advertised endpoint. h2 prior knowledge begins with 'P'; JR's bounded
    /// length-prefixed hello begins with zero. Peek without consuming either preface.
    pub fn serve(
        self: &Arc<Self>,
        listener: TcpListener,
    ) -> ReceiverStream<Result<TcpStream, io::Error>> {
        let (tx, rx) = mpsc::channel(32);
        let mesh = self.clone();
        tokio::spawn(async move {
            let permits = Arc::new(Semaphore::new(128));
            loop {
                let (stream, _) = match listener.accept().await {
                    Ok(s) => s,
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
                    let mut first = [0];
                    if !matches!(timeout(DEADLINE, stream.peek(&mut first)).await, Ok(Ok(1))) {
                        return;
                    }
                    match first[0] {
                        b'P' => {
                            let _ = tx.send(Ok(stream)).await;
                        }
                        0 => {
                            let _slot = permit;
                            if mesh.session(stream, None).await.is_err() {
                                mesh.event(
                                    &OperationContext::new(),
                                    "enroll",
                                    "inbound session failed",
                                    None,
                                    Severity::Debug,
                                );
                            }
                        }
                        _ => (),
                    }
                });
            }
        });
        ReceiverStream::new(rx)
    }
    pub async fn dial(self: Arc<Self>) {
        let mut workers = HashMap::<(String, String), tokio::task::JoinHandle<()>>::new();
        loop {
            workers.retain(|_, t| !t.is_finished());
            for (id, url) in self.peers.read().unwrap().clone() {
                if self
                    .routes
                    .lock()
                    .unwrap()
                    .1
                    .get(&id)
                    .is_some_and(|s| s.url == url)
                    || workers.contains_key(&(id.clone(), url.clone()))
                {
                    continue;
                }
                let mesh = self.clone();
                workers.insert(
                    (id.clone(), url.clone()),
                    tokio::spawn(async move {
                        let Ok(uri) = url.parse::<tonic::codegen::http::Uri>() else {
                            return;
                        };
                        let Some(host) = uri.host() else { return };
                        if let Ok(Ok(stream)) = timeout(
                            DEADLINE,
                            TcpStream::connect((
                                host.trim_matches(['[', ']']),
                                uri.port_u16().unwrap_or(80),
                            )),
                        )
                        .await
                        {
                            if mesh.session(stream, Some((&id, &url))).await.is_err() {
                                mesh.event(
                                    &OperationContext::new(),
                                    "enroll",
                                    "outbound session failed",
                                    Some(&id),
                                    Severity::Debug,
                                );
                            }
                        }
                    }),
                );
            }
            sleep(Duration::from_millis(250)).await;
        }
    }
    async fn session(&self, stream: TcpStream, expected: Option<(&str, &str)>) -> io::Result<()> {
        let source = stream.peer_addr()?.ip();
        let (tx, mut rx) = mpsc::channel(32);
        let (peer, mut conn) = tcp::open_matching(
            stream,
            &self.local,
            |id| {
                expected.is_none_or(|(e, _)| {
                    id == e
                        || (self.manual_aliases.contains(e)
                            && !self.found.lock().unwrap().contains(e))
                })
            },
            tx,
            DEADLINE,
        )
        .await?;
        let id = peer.id.clone();
        let ctx = OperationContext::new();
        // Exchange only the return port, never namespace data. Don't trust a forwarded host.
        let intro = self
            .message(&ctx, ENROLL, self.listen.port().to_be_bytes().to_vec())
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
        if port == 0 || message.kind != ENROLL {
            return Err(io::Error::other("bad enrollment"));
        }
        let closed = conn.closed();
        let token = uuid::Uuid::new_v4();
        let preferred = expected.is_some() == (self.local.id < id);
        {
            let mut peers = self.peers.write().unwrap();
            let Some(store) = self.store.upgrade() else {
                return Ok(());
            };
            if let Some((candidate, url)) = expected {
                if !peers.get(candidate).is_some_and(|s| s == url) {
                    return Ok(());
                }
                if candidate != id {
                    if self.found.lock().unwrap().contains(candidate)
                        || peers.get(&id).is_some_and(|s| s != url)
                    {
                        return Ok(());
                    }
                    peers.remove(candidate);
                    peers.insert(id.clone(), url.into());
                    store.remove_peer(candidate);
                }
            }
            let url = peers
                .get(&id)
                .cloned()
                .unwrap_or_else(|| format!("http://{}", SocketAddr::new(source, port)));
            let mut routes = self.routes.lock().unwrap();
            if routes
                .1
                .get(&id)
                .is_some_and(|s| s.url == url && (s.preferred || !preferred))
            {
                return Ok(());
            }
            store.set_peer(&id, &url).map_err(io::Error::other)?;
            store.remember_peer(&id).map_err(io::Error::other)?;
            enrollment::found(&self.found, &id);
            routes.0.enroll(peer, Lane::new(conn, 32, DEADLINE));
            routes.1.insert(
                id.clone(),
                Session {
                    url,
                    preferred,
                    token,
                },
            );
        }
        self.event(&ctx, "enroll", "peer enrolled", Some(&id), Severity::Info);
        tokio::select! {
            _ = closed => (),
            _ = self.receive(&id, rx) => (),
        }
        let mut routes = self.routes.lock().unwrap();
        if routes.1.get(&id).is_some_and(|s| s.token == token) {
            routes.1.remove(&id);
            routes.0.leave(&id);
            self.event(&ctx, "leave", "peer unreachable", Some(&id), Severity::Info);
        }
        Ok(())
    }

    /// A live, enrolled session is the sole reachability signal for a managed route.
    pub(crate) fn reachable(&self, id: &str, url: &str) -> bool {
        self.routes
            .lock()
            .unwrap()
            .1
            .get(id)
            .is_some_and(|s| s.url == url)
    }

    async fn receive(&self, id: &str, mut rx: mpsc::Receiver<Incoming>) {
        while let Some(frame) = rx.recv().await {
            match frame {
                Incoming::Reply(reply) => {
                    if let [value @ (0 | 1)] = reply.payload.as_slice()
                        && let Some(tx) = self.answers.lock().unwrap().get(&reply.message_id)
                    {
                        let _ = tx.try_send((id.to_owned(), *value == 1));
                    }
                }
                Incoming::Delivery {
                    message, respond, ..
                } => {
                    let Some(ctx) = message
                        .label("operation")
                        .and_then(|v| OperationContext::from_id(v).ok())
                    else {
                        continue;
                    };
                    let Ok(path) = std::str::from_utf8(&message.payload) else {
                        continue;
                    };
                    if !path.starts_with('/') || path.len() > 4096 {
                        continue;
                    }
                    match message.kind.as_str() {
                        UPDATE => {
                            if let Some(s) = self.store.upgrade() {
                                s.peer_changed(&id, path);
                                self.event(
                                    &ctx,
                                    UPDATE,
                                    "hint received",
                                    Some(&id),
                                    Severity::Debug,
                                );
                            }
                        }
                        ASK => {
                            let claimed = self.claims.lock().unwrap().contains(path);
                            let backing = self.backing.clone();
                            let path = path.to_owned();
                            let exists = tokio::task::spawn_blocking(move || {
                                backing
                                    .entry_path(&path)
                                    .and_then(|p| std::fs::symlink_metadata(&p))
                            })
                            .await;
                            let answer = match exists {
                                Ok(Ok(_)) => true,
                                Ok(Err(e)) if e.kind() == io::ErrorKind::NotFound => claimed,
                                _ => {
                                    self.event(
                                        &ctx,
                                        ASK,
                                        "local lookup failed",
                                        Some(&id),
                                        Severity::Warning,
                                    );
                                    continue;
                                }
                            };
                            if respond.reply(vec![u8::from(answer)]).is_err() {
                                self.event(
                                    &ctx,
                                    ASK,
                                    "reply not queued",
                                    Some(&id),
                                    Severity::Warning,
                                );
                            }
                        }
                        _ => (),
                    }
                }
            }
        }
    }
    pub async fn claim<'a>(
        &'a self,
        ctx: &OperationContext,
        path: &str,
    ) -> Result<Claim<'a>, StoreError> {
        if !self.claims.lock().unwrap().insert(path.into()) {
            return Err(StoreError::Local(libc::EEXIST));
        }
        let guard = Claim(self, path.into());
        let mut waiting: HashSet<_> = self.peers.read().unwrap().keys().cloned().collect();
        // Include one-sided inbound peers even during a network blip.
        waiting.extend(self.found.lock().unwrap().iter().cloned());
        if waiting.is_empty() {
            return Ok(guard);
        }
        let msg = self.message(ctx, ASK, path.as_bytes().to_vec());
        let key = msg.id.clone();
        let (tx, mut rx) = mpsc::channel(waiting.len());
        self.answers.lock().unwrap().insert(key.clone(), tx);
        let _pending = PendingGuard(&self.answers, key);
        {
            let routes = self.routes.lock().unwrap();
            if waiting.iter().any(|id| !routes.1.contains_key(id)) {
                self.event(
                    ctx,
                    ASK,
                    "incomplete create answers",
                    None,
                    Severity::Warning,
                );
                return Err(StoreError::Local(libc::ETIMEDOUT));
            }
            routes.0.publish(msg);
        }
        let mut occupied = false;
        let complete = timeout(DEADLINE, async {
            while !waiting.is_empty() {
                let Some((peer, exists)) = rx.recv().await else {
                    break;
                };
                if waiting.remove(&peer) {
                    occupied |= exists;
                }
            }
        })
        .await;
        if occupied {
            Err(StoreError::Local(libc::EEXIST))
        } else if complete.is_err() || !waiting.is_empty() {
            self.event(
                ctx,
                ASK,
                "incomplete create answers",
                None,
                Severity::Warning,
            );
            Err(StoreError::Local(libc::ETIMEDOUT))
        } else {
            Ok(guard)
        }
    }
    pub async fn updates(self: Arc<Self>, mut input: mpsc::Receiver<(OperationContext, String)>) {
        while let Some((ctx, path)) = input.recv().await {
            let mut p = self.routes.lock().unwrap().0.publish(self.message(
                &ctx,
                UPDATE,
                path.into_bytes(),
            ));
            let ids: Vec<_> = p.recipients().map(str::to_owned).collect();
            for id in ids {
                if p.outcome(&id).await == Some(Outcome::Admitted) {
                    self.event(&ctx, UPDATE, "hint admitted", Some(&id), Severity::Debug);
                } else {
                    self.event(
                        &ctx,
                        UPDATE,
                        "update not admitted",
                        Some(&id),
                        Severity::Warning,
                    );
                }
            }
        }
    }
}
struct PendingGuard<'a>(&'a Answers, String);
impl Drop for PendingGuard<'_> {
    fn drop(&mut self) {
        self.0.lock().unwrap().remove(&self.1);
    }
}
pub(crate) struct Claim<'a>(&'a Mesh, String);
impl Drop for Claim<'_> {
    fn drop(&mut self) {
        self.0.claims.lock().unwrap().remove(&self.1);
    }
}
