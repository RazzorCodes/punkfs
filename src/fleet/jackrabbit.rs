//! Filesystem claim and cache-hint policy. LAN transport belongs to Jackrabbit.
use crate::{
    core::backing::Backing,
    fleet::{enrollment, peer},
    store::{Store, StoreError},
    telemetry::{OperationContext, Severity},
};
use jackrabbit::{
    AvahiSettings, DiscoveryEvent, Endpoint, MeshHandler, MeshSettings, Message, Outcome, Peer,
    PeerClock, PeerMesh, StaticPeer,
    tcp::{Incoming, Responder},
};
use std::{
    collections::{HashMap, HashSet},
    io,
    net::SocketAddr,
    path::Path,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};
use tokio::{sync::mpsc, time::timeout};
const ASK: &str = "punkfs.exists";
const UPDATE: &str = "punkfs.update";
const ENROLL: &str = "punkfs.enroll";
const DEADLINE: Duration = Duration::from_secs(3);
type Answers = Mutex<HashMap<String, mpsc::Sender<(String, bool)>>>;
pub(crate) struct Mesh {
    pub transport: Arc<PeerMesh>,
    app: Arc<Application>,
}
struct Application {
    backing: Arc<Backing>,
    store: Weak<Store>,
    claims: Mutex<HashSet<String>>,
    answers: Answers,
}
impl MeshHandler for Application {
    fn registered(&self, id: &str, url: &str, alias: Option<&str>) -> io::Result<()> {
        let store = self
            .store
            .upgrade()
            .ok_or_else(|| io::Error::other("store stopped"))?;
        store.set_peer(id, url).map_err(io::Error::other)?;
        store.remember_peer(id).map_err(io::Error::other)?;
        if let Some(alias) = alias {
            store.remove_peer(alias);
        }
        enrollment::log(Severity::Info, "peer found", Some(id), None);
        self.event(
            &OperationContext::new(),
            "enroll",
            "peer enrolled",
            Some(id),
            Severity::Info,
        );
        Ok(())
    }
    fn enrollment_failed(&self, id: Option<&str>) {
        self.event(
            &OperationContext::new(),
            "enroll",
            if id.is_some() {
                "outbound session failed"
            } else {
                "inbound session failed"
            },
            id,
            Severity::Debug,
        );
    }
    fn disconnected(&self, id: &str) {
        self.event(
            &OperationContext::new(),
            "leave",
            "peer unreachable",
            Some(id),
            Severity::Info,
        );
    }
    fn discovery(&self, event: DiscoveryEvent) {
        enrollment::report(event)
    }
    fn incoming<'a>(
        &'a self,
        id: &'a str,
        frame: Incoming,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            match frame {
                Incoming::Delivery {
                    message, respond, ..
                } => self.receive_message(id, message, respond).await,
                Incoming::Reply(r) => {
                    if r.peer == id
                        && let [v @ (0 | 1)] = r.payload.as_slice()
                        && let Some(tx) = self.answers.lock().unwrap().get(&r.message_id)
                    {
                        let _ = tx.try_send((id.into(), *v == 1));
                    }
                }
            }
        })
    }
}
impl Application {
    fn event(
        &self,
        ctx: &OperationContext,
        op: &str,
        msg: &str,
        id: Option<&str>,
        severity: Severity,
    ) {
        peer::log(ctx, severity, op, msg, self.backing.node_id(), id)
    }
    async fn receive_message(&self, id: &str, message: Arc<Message>, respond: Responder) {
        let Some(ctx) = message
            .label("operation")
            .and_then(|value| OperationContext::from_id(value).ok())
        else {
            return;
        };
        let Ok(path) = std::str::from_utf8(&message.payload) else {
            return;
        };
        if !path.starts_with('/') || path.len() > 4096 {
            return;
        }
        match message.kind.as_str() {
            UPDATE => {
                if let Some(store) = self.store.upgrade() {
                    store.peer_changed(id, path);
                    self.event(&ctx, UPDATE, "hint received", Some(id), Severity::Debug);
                }
            }
            ASK => {
                let claimed = self.claims.lock().unwrap().contains(path);
                let backing = self.backing.clone();
                let path = path.to_owned();
                let exists = tokio::task::spawn_blocking(move || {
                    backing
                        .entry_path(&path)
                        .and_then(|real| std::fs::symlink_metadata(&real))
                })
                .await;
                let answer = match exists {
                    Ok(Ok(_)) => true,
                    Ok(Err(error)) if error.kind() == io::ErrorKind::NotFound => claimed,
                    _ => {
                        self.event(
                            &ctx,
                            ASK,
                            "local lookup failed",
                            Some(id),
                            Severity::Warning,
                        );
                        return;
                    }
                };
                if respond.reply(vec![u8::from(answer)]).is_err() {
                    self.event(&ctx, ASK, "reply not queued", Some(id), Severity::Warning);
                }
            }
            _ => (),
        }
    }
}
impl Mesh {
    pub fn new(
        listen: SocketAddr,
        state: &Path,
        peers: &[(String, String)],
        known_ids: HashSet<String>,
        discovery: Option<AvahiSettings>,
        backing: Arc<Backing>,
        store: &Arc<Store>,
    ) -> io::Result<Arc<Self>> {
        let app = Arc::new(Application {
            backing,
            store: Arc::downgrade(store),
            claims: Default::default(),
            answers: Default::default(),
        });
        let static_peers = peers
            .iter()
            .map(|(id, url)| {
                let uri = url
                    .parse::<tonic::codegen::http::Uri>()
                    .map_err(io::Error::other)?;
                if uri.scheme_str() != Some("http") || uri.path() != "/" || uri.query().is_some() {
                    return Err(io::Error::other(
                        "static peer must be a plaintext HTTP endpoint",
                    ));
                }
                let host = uri
                    .host()
                    .ok_or_else(|| io::Error::other("static peer needs a host"))?
                    .trim_matches(['[', ']']);
                Ok(StaticPeer {
                    id: id.clone(),
                    endpoint: Endpoint::new(host, uri.port_u16().unwrap_or(80)),
                    allow_alias: !known_ids.contains(id),
                })
            })
            .collect::<io::Result<Vec<_>>>()?;
        let transport = PeerMesh::new_with_work(
            MeshSettings {
                local: Peer::new(app.backing.node_id(), [ASK, UPDATE, ENROLL]),
                listen,
                enrollment_kind: ENROLL.into(),
                static_peers,
                known_ids,
                discovery,
            },
            PeerClock::open(state)?,
            app.clone(),
            store.work_handler(),
        )?;
        Ok(Arc::new(Self { app, transport }))
    }
    pub(crate) fn reachable(&self, id: &str, url: &str) -> bool {
        self.transport.reachable(id, url)
    }
    fn message(&self, ctx: &OperationContext, kind: &str, data: Vec<u8>) -> Message {
        self.transport
            .message(kind, "1", data)
            .with_label("operation", ctx.id().to_string())
    }
    pub async fn claim<'a>(
        &'a self,
        ctx: &OperationContext,
        path: &str,
    ) -> Result<Claim<'a>, StoreError> {
        if !self.app.claims.lock().unwrap().insert(path.into()) {
            return Err(StoreError::Local(libc::EEXIST));
        }
        let guard = Claim(self, path.into());
        let mut waiting = self.transport.known_peers();
        if waiting.is_empty() {
            return Ok(guard);
        }
        let message = self.message(ctx, ASK, path.as_bytes().to_vec());
        let key = message.id.clone();
        let (tx, mut rx) = mpsc::channel(waiting.len());
        self.app.answers.lock().unwrap().insert(key.clone(), tx);
        let _pending = PendingGuard(&self.app.answers, key);
        {
            if self
                .transport
                .publish_if_online(&waiting, message)
                .is_none()
            {
                self.app.event(
                    ctx,
                    ASK,
                    "incomplete create answers",
                    None,
                    Severity::Warning,
                );
                return Err(StoreError::Local(libc::ETIMEDOUT));
            }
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
            self.app.event(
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
            let mut publication =
                self.transport
                    .publish(self.message(&ctx, UPDATE, path.into_bytes()));
            let ids: Vec<_> = publication.recipients().map(str::to_owned).collect();
            for id in ids {
                if publication.outcome(&id).await == Some(Outcome::Admitted) {
                    self.app
                        .event(&ctx, UPDATE, "hint admitted", Some(&id), Severity::Debug);
                } else {
                    self.app.event(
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
        self.0.app.claims.lock().unwrap().remove(&self.1);
    }
}
