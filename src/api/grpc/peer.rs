//! Startup inventory exchange and best-effort publication of new files and symlinks.
//!
//! Complete inventories reconcile one owner's catalog. Peers may be configured
//! or discovered; the node ID is a routing check, not authentication.
use std::collections::{HashMap, HashSet, VecDeque};
use std::io;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use prost::Message;
use tokio::sync::mpsc;
use tonic::service::interceptor::InterceptedService;
use tonic::transport::{Channel, Endpoint};
use tonic::{Request, Response, Status};

use crate::core::backing::Backing;
use crate::fleet::enrollment::{Found, Peers};
use crate::grpc::{Target, check_target, service::to_proto_attr};
use crate::punk_fs::peer_metadata_client::PeerMetadataClient;
use crate::punk_fs::peer_metadata_server::PeerMetadata;
use crate::punk_fs::{
    FileKind, HandshakeRequest, HandshakeResponse, PublishCreateRequest, PublishCreateResponse,
    PublishedEntry,
};
use crate::store::{Store, entry_from_attr};
use crate::telemetry::{self, Event, OperationContext, Severity};

const MAX_ENTRIES: usize = 4096;
const MAX_BYTES: usize = 2 * 1024 * 1024;
const QUEUE_CAPACITY: usize = 64;
const MAX_CREATE_BYTES: usize = 64 * 1024;
const RPC_TIMEOUT: Duration = Duration::from_secs(2);

fn log(
    ctx: &OperationContext,
    severity: Severity,
    operation: &str,
    message: &str,
    node: &str,
    peer: Option<&str>,
    count: Option<usize>,
) {
    let Some(logger) = telemetry::global() else {
        return;
    };
    if !logger.enabled(severity) {
        return;
    }
    let mut event = Event::new(severity, "peer.metadata", message);
    event.operation = Some(operation.into());
    event
        .fields
        .insert("node_id".into(), serde_json::json!(node));
    if let Some(peer) = peer {
        event
            .fields
            .insert("peer_id".into(), serde_json::json!(peer));
    }
    if let Some(count) = count {
        event
            .fields
            .insert("entries".into(), serde_json::json!(count));
    }
    logger.emit_in(ctx, event);
}

fn valid_path(path: &str) -> bool {
    path.starts_with('/')
        && path.len() <= 4096
        && path != "/"
        && !path.as_bytes().contains(&0)
        && path[1..]
            .split('/')
            .all(|part| !part.is_empty() && part != "." && part != "..")
}

fn validate(entries: &[PublishedEntry], create: bool) -> Result<(), Status> {
    if entries.len() > MAX_ENTRIES
        || entries.iter().map(Message::encoded_len).sum::<usize>()
            > if create { MAX_CREATE_BYTES } else { MAX_BYTES }
    {
        return Err(Status::resource_exhausted("metadata batch exceeds limit"));
    }
    let mut names = HashMap::new();
    let mut files = 0;
    for entry in entries {
        if !valid_path(&entry.path) || names.contains_key(entry.path.as_str()) {
            return Err(Status::invalid_argument(
                "invalid or duplicate metadata path",
            ));
        }
        let attr = entry
            .attr
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("missing metadata"))?;
        if uuid::Uuid::parse_str(&attr.guid).is_err() {
            return Err(Status::invalid_argument("invalid guid"));
        }
        match FileKind::try_from(attr.kind) {
            Ok(FileKind::Directory) => {
                names.insert(entry.path.as_str(), true);
            }
            Ok(FileKind::File | FileKind::Symlink) => {
                files += 1;
                names.insert(entry.path.as_str(), false);
            }
            _ => return Err(Status::invalid_argument("unsupported metadata kind")),
        }
    }
    if create && files != 1 {
        return Err(Status::invalid_argument(
            "create publication must contain one file or symlink",
        ));
    }
    for entry in entries {
        let mut parent = Path::new(&entry.path).parent();
        while let Some(path) = parent {
            if path == Path::new("/") || path.as_os_str().is_empty() {
                break;
            }
            let exists = path.to_str().and_then(|parent| names.get(parent)).copied() == Some(true);
            if !exists {
                return Err(Status::invalid_argument("missing directory metadata"));
            }
            parent = path.parent();
        }
    }
    if create {
        let file = entries
            .iter()
            .find(|entry| {
                entry.attr.as_ref().is_some_and(|attr| {
                    attr.kind == FileKind::File as i32 || attr.kind == FileKind::Symlink as i32
                })
            })
            .expect("one file or symlink");
        if entries
            .iter()
            .any(|entry| entry.path != file.path && !Path::new(&file.path).starts_with(&entry.path))
        {
            return Err(Status::invalid_argument("unrelated create metadata"));
        }
    }
    Ok(())
}

fn apply(
    store: &Store,
    ctx: &OperationContext,
    peer: &str,
    mut entries: Vec<PublishedEntry>,
    full_snapshot: bool,
) -> Result<usize, Status> {
    entries.sort_by_key(|entry| entry.path.len());
    let entries: Vec<_> = entries
        .into_iter()
        .map(|entry| entry_from_attr(0, &entry.path, entry.attr.expect("validated"), peer))
        .collect();
    if full_snapshot {
        store
            .reconcile_owner_snapshot_in(ctx, peer, entries)
            .map_err(|e| Status::internal(format!("metadata reconciliation failed: {e:?}")))
    } else {
        store
            .ingest_peer_entries(ctx, peer, entries)
            .map_err(|e| Status::internal(format!("metadata publication failed: {e:?}")))
    }
}

/// Scan the local backing folder at startup and populate `redb` + cache.
pub(crate) fn scan_local_startup(
    backing: &Backing,
    store: &Store,
    ctx: &OperationContext,
) -> io::Result<usize> {
    let entries = inventory(backing, ctx, false)?;
    let node_id = backing.node_id().to_owned();
    let converted: Vec<_> = entries
        .into_iter()
        .filter_map(|entry| Some(entry_from_attr(0, &entry.path, entry.attr?, &node_id)))
        .collect();
    store
        .reconcile_owner_snapshot_in(ctx, &node_id, converted)
        .map_err(|e| io::Error::other(format!("local metadata reconciliation failed: {e:?}")))
}

fn published(backing: &Backing, path: &str) -> io::Result<PublishedEntry> {
    let real = backing.entry_path(path)?;
    let attr = backing.attr_for(path, &real)?;
    Ok(PublishedEntry {
        path: path.into(),
        attr: Some(to_proto_attr(&attr)),
    })
}

/// Scan only the local backing descriptor. Failure means no complete inventory;
/// callers must not translate it into an empty snapshot or a deletion.
fn inventory(
    backing: &Backing,
    _ctx: &OperationContext,
    bounded: bool,
) -> io::Result<Vec<PublishedEntry>> {
    let mut queue = VecDeque::from(["/".to_owned()]);
    let mut entries = Vec::new();
    let mut bytes = 0usize;
    while let Some(directory) = queue.pop_front() {
        let real = backing.existing(&directory)?;
        for item in std::fs::read_dir(&real)? {
            let item = item?;
            let name = item
                .file_name()
                .into_string()
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "non-UTF8 backing name"))?;
            let path = if directory == "/" {
                format!("/{name}")
            } else {
                format!("{directory}/{name}")
            };
            if !valid_path(&path) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "invalid backing name",
                ));
            }
            let entry = published(backing, &path)?;
            if entry
                .attr
                .as_ref()
                .is_some_and(|a| a.kind == FileKind::Directory as i32)
            {
                queue.push_back(path);
            }
            bytes = bytes.saturating_add(entry.encoded_len());
            entries.push(entry);
            if bounded && (entries.len() > MAX_ENTRIES || bytes > MAX_BYTES) {
                return Err(io::Error::other("backing inventory exceeds metadata limit"));
            }
        }
    }
    Ok(entries)
}

pub(crate) struct Publication {
    ctx: OperationContext,
    entries: Vec<PublishedEntry>,
}

/// Lightweight, nonblocking producer used after a successful local create.
#[derive(Clone)]
pub(crate) struct Publisher {
    backing: Arc<Backing>,
    tx: mpsc::Sender<Publication>,
}

impl Publisher {
    pub(crate) fn created(&self, ctx: &OperationContext, path: &str) {
        let result = (|| -> io::Result<Vec<PublishedEntry>> {
            let mut paths = Vec::new();
            let mut current = Path::new(path).parent();
            while let Some(parent) = current {
                let p = parent
                    .to_str()
                    .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "non-UTF8 parent"))?;
                if p.is_empty() || p == "/" {
                    break;
                }
                paths.push(p.to_owned());
                current = parent.parent();
            }
            paths.reverse();
            paths.push(path.to_owned());
            paths
                .iter()
                .map(|path| published(&self.backing, path))
                .collect()
        })();
        match result {
            Ok(entries) => {
                if validate(&entries, true).is_err() {
                    log(
                        ctx,
                        Severity::Warning,
                        "publish_create",
                        "creation metadata exceeds publication limits",
                        self.backing.node_id(),
                        None,
                        None,
                    );
                    return;
                }
                if self
                    .tx
                    .try_send(Publication {
                        ctx: ctx.clone(),
                        entries,
                    })
                    .is_err()
                {
                    log(
                        ctx,
                        Severity::Warning,
                        "publish_create",
                        "metadata publication queue unavailable",
                        self.backing.node_id(),
                        None,
                        None,
                    );
                }
            }
            Err(_) => log(
                ctx,
                Severity::Warning,
                "publish_create",
                "could not collect creation metadata",
                self.backing.node_id(),
                None,
                None,
            ),
        }
    }
}

pub(crate) fn publisher(backing: Arc<Backing>) -> (Publisher, mpsc::Receiver<Publication>) {
    let (tx, rx) = mpsc::channel(QUEUE_CAPACITY);
    (Publisher { backing, tx }, rx)
}

/// Candidate ID, endpoint, and whether it is from static configuration.
pub(crate) type AddPeer = mpsc::UnboundedSender<(String, String, bool)>;

pub(crate) struct Control {
    backing: Arc<Backing>,
    store: Arc<Store>,
    peers: HashSet<String>,
    enrollment: Option<(Peers, Found)>,
}
impl Control {
    pub(crate) fn new(
        backing: Arc<Backing>,
        store: Arc<Store>,
        peers: &[(String, String)],
    ) -> Self {
        Self {
            backing,
            store,
            peers: peers.iter().map(|(id, _)| id.clone()).collect(),
            enrollment: None,
        }
    }
    pub(crate) fn allow_enrollment(mut self, candidates: Peers, found: Found) -> Self {
        self.enrollment = Some((candidates, found));
        self
    }
    fn check<T>(&self, request: &Request<T>, peer: &str) -> Result<(), Status> {
        check_target(request, self.backing.node_id())?;
        if peer.is_empty() || peer == self.backing.node_id() {
            return Err(Status::invalid_argument("invalid peer ID"));
        }
        if self.enrollment.is_none() && !self.peers.contains(peer) {
            return Err(Status::permission_denied("peer is not configured"));
        }
        Ok(())
    }
}

#[tonic::async_trait]
impl PeerMetadata for Control {
    async fn handshake(
        &self,
        request: Request<HandshakeRequest>,
    ) -> Result<Response<HandshakeResponse>, Status> {
        let ctx = OperationContext::from_request(&request)?;
        let req = request.get_ref();
        if let Err(err) = self
            .check(&request, &req.node_id)
            .and_then(|_| validate(&req.entries, false))
        {
            log(
                &ctx,
                Severity::Warning,
                "handshake",
                "peer handshake rejected",
                self.backing.node_id(),
                None,
                None,
            );
            return Err(err);
        }
        let return_url = if req.listen_addr.is_empty() {
            None
        } else {
            let mut addr: SocketAddr = req
                .listen_addr
                .parse()
                .map_err(|_| Status::invalid_argument("invalid return address"))?;
            if addr.port() == 0 {
                return Err(Status::invalid_argument("invalid return port"));
            }
            if addr.ip().is_unspecified() {
                let remote = request
                    .remote_addr()
                    .ok_or_else(|| Status::invalid_argument("missing TCP source address"))?;
                addr.set_ip(remote.ip().to_canonical());
            }
            Some(format!("http://{addr}"))
        };
        let req = request.into_inner();
        let backing = self.backing.clone();
        let scan_context = ctx.clone();
        let snapshot =
            tokio::task::spawn_blocking(move || inventory(&backing, &scan_context, true))
                .await
                .map_err(|_| Status::internal("inventory worker failed"))?
                .map_err(|_| Status::unavailable("local inventory unavailable"));
        let snapshot = match snapshot {
            Ok(snapshot) => snapshot,
            Err(err) => {
                log(
                    &ctx,
                    Severity::Warning,
                    "handshake",
                    "local inventory unavailable",
                    self.backing.node_id(),
                    Some(&req.node_id),
                    None,
                );
                return Err(err);
            }
        };
        // Do not expose the caller's files without a way to reach their owner.
        // Discovered peers establish their routes through their own outbound
        // handshakes; a one-sided static dial instead supplies a return address.
        let _candidates = self
            .enrollment
            .as_ref()
            .map(|(peers, _)| peers.write().unwrap());
        if !self.store.has_peer(&req.node_id)
            && let Some(url) = return_url
        {
            self.store
                .set_peer(&req.node_id, &url)
                .map_err(|_| Status::invalid_argument("invalid return endpoint"))?;
        }
        if self.store.has_peer(&req.node_id) {
            let count = apply(&self.store, &ctx, &req.node_id, req.entries, true)?;
            self.store
                .remember_peer(&req.node_id)
                .map_err(|_| Status::internal("peer persistence failed"))?;
            if let Some((_, found)) = &self.enrollment {
                crate::fleet::enrollment::found(found, &req.node_id);
            }
            log(
                &ctx,
                Severity::Info,
                "handshake",
                "peer inventory accepted",
                self.backing.node_id(),
                Some(&req.node_id),
                Some(count),
            );
        }
        Ok(ctx.response(HandshakeResponse {
            node_id: self.backing.node_id().into(),
            entries: snapshot,
        }))
    }
    async fn publish_create(
        &self,
        request: Request<PublishCreateRequest>,
    ) -> Result<Response<PublishCreateResponse>, Status> {
        let ctx = OperationContext::from_request(&request)?;
        let req = request.get_ref();
        if let Err(err) = self
            .check(&request, &req.node_id)
            .and_then(|_| validate(&req.entries, true))
        {
            log(
                &ctx,
                Severity::Warning,
                "publish_create",
                "creation metadata rejected",
                self.backing.node_id(),
                None,
                None,
            );
            return Err(err);
        }
        let req = request.into_inner();
        let _candidates = self
            .enrollment
            .as_ref()
            .map(|(peers, _)| peers.read().unwrap());
        if !self.store.has_peer(&req.node_id) {
            log(
                &ctx,
                Severity::Debug,
                "publish_create",
                "peer route not established",
                self.backing.node_id(),
                Some(&req.node_id),
                None,
            );
            return Err(Status::failed_precondition("peer route not established"));
        }
        let count = apply(&self.store, &ctx, &req.node_id, req.entries, false)?;
        log(
            &ctx,
            Severity::Debug,
            "publish_create",
            "creation metadata accepted",
            self.backing.node_id(),
            Some(&req.node_id),
            Some(count),
        );
        Ok(ctx.response(PublishCreateResponse {}))
    }
}

fn client(
    url: &str,
    peer: &str,
) -> Result<PeerMetadataClient<InterceptedService<Channel, Target>>, tonic::transport::Error> {
    let channel = Endpoint::from_shared(url.to_owned())?
        .connect_timeout(RPC_TIMEOUT)
        .timeout(RPC_TIMEOUT)
        .connect_lazy();
    Ok(PeerMetadataClient::with_interceptor(channel, Target::new(peer)))
}

/// Start one retrying initial handshake per peer and the creation publisher.
pub(crate) fn start(
    runtime: &tokio::runtime::Runtime,
    backing: Arc<Backing>,
    store: Arc<Store>,
    peers: Peers,
    found: Found,
    known: HashSet<String>,
    listen: SocketAddr,
    mut rx: mpsc::Receiver<Publication>,
) -> AddPeer {
    let (add_tx, mut add_rx) = mpsc::unbounded_channel::<(String, String, bool)>();
    let task_backing = backing.clone();
    let task_store = store.clone();
    runtime.spawn(async move {
        while let Some((peer, url, manual)) = add_rx.recv().await {
            let allow_alias = manual && !known.contains(&peer);
            let backing = task_backing.clone();
            let store = task_store.clone();
            let peers = peers.clone();
            let found = found.clone();
            tokio::spawn(async move {
                let mut delay = Duration::from_millis(250);
                let mut first = true;
                let ctx = OperationContext::new();
                loop {
                    if peers.read().unwrap().get(&peer) != Some(&url) {
                        break;
                    }
                    let scan = backing.clone();
                    let scan_context = ctx.clone();
                    let result = async {
                        let endpoint = Endpoint::from_shared(url.clone())
                            .map_err(|_| Status::invalid_argument("invalid endpoint"))?
                            .connect_timeout(RPC_TIMEOUT)
                            .timeout(RPC_TIMEOUT);
                        let channel = endpoint
                            .connect()
                            .await
                            .map_err(|_| Status::unavailable("peer unavailable"))?;
                        let target = if allow_alias && !found.lock().unwrap().contains(&peer) {
                            Target::default()
                        } else {
                            Target::new(&peer)
                        };
                        let mut client = PeerMetadataClient::with_interceptor(channel, target);
                        let entries = tokio::task::spawn_blocking(move || {
                            inventory(&scan, &scan_context, true)
                        })
                        .await
                        .map_err(|_| Status::internal("inventory worker failed"))?
                        .map_err(|_| Status::unavailable("inventory unavailable"))?;
                        let listen_addr = if manual { listen.to_string() } else { String::new() };
                        let response = client
                            .handshake(ctx.request(HandshakeRequest {
                                node_id: backing.node_id().into(),
                                entries,
                                listen_addr,
                            }))
                            .await?
                            .into_inner();
                        if response.node_id.is_empty() || response.node_id == backing.node_id() {
                            return Err(Status::failed_precondition("invalid peer identity"));
                        }
                        validate(&response.entries, false)?;
                        let actual = response.node_id;
                        let mut registry = peers.write().unwrap();
                        if registry.get(&peer) != Some(&url) {
                            return Err(Status::cancelled("peer endpoint changed"));
                        }
                        if actual != peer {
                            if !allow_alias || found.lock().unwrap().contains(&peer) {
                                return Err(Status::failed_precondition("peer ID changed"));
                            }
                            if registry.get(&actual).is_some_and(|current| current != &url) {
                                return Err(Status::failed_precondition(
                                    "peer already has another endpoint",
                                ));
                            }
                        }
                        store
                            .set_peer(&actual, &url)
                            .map_err(|_| Status::internal("invalid peer endpoint"))?;
                        let count = apply(&store, &ctx, &actual, response.entries, true)?;
                        store
                            .remember_peer(&actual)
                            .map_err(|_| Status::internal("peer persistence failed"))?;
                        if actual != peer {
                            registry.remove(&peer);
                            registry.insert(actual.clone(), url.clone());
                            store.remove_peer(&peer);
                        }
                        crate::fleet::enrollment::found(&found, &actual);
                        Ok::<_, Status>((actual, count))
                    }
                    .await;
                    match result {
                        Ok((actual, count)) => {
                            log(
                                &ctx,
                                Severity::Info,
                                "handshake",
                                "peer handshake completed",
                                backing.node_id(),
                                Some(&actual),
                                Some(count),
                            );
                            break;
                        }
                        Err(_) => {
                            log(
                                &ctx,
                                if first {
                                    Severity::Warning
                                } else {
                                    Severity::Debug
                                },
                                "handshake",
                                "peer handshake failed; retrying",
                                backing.node_id(),
                                Some(&peer),
                                None,
                            );
                            first = false;
                        }
                    }
                    tokio::time::sleep(delay).await;
                    delay = (delay * 2).min(Duration::from_secs(10));
                }
            });
        }
    });
    runtime.spawn(async move {
        while let Some(publication) = rx.recv().await {
            let mut tasks = tokio::task::JoinSet::new();
            for (peer, url) in store.peer_routes() {
                let ctx = publication.ctx.clone();
                let entries = publication.entries.clone();
                let node = backing.node_id().to_owned();
                tasks.spawn(async move {
                    let mut result = Err(Status::unavailable("publication not attempted"));
                    for attempt in 0..3 {
                        result = async {
                            validate(&entries, true)?;
                            let mut client = client(&url, &peer)
                                .map_err(|_| Status::unavailable("invalid endpoint"))?;
                            client
                                .publish_create(ctx.request(PublishCreateRequest {
                                    node_id: node.clone(),
                                    entries: entries.clone(),
                                }))
                                .await?;
                            Ok::<(), Status>(())
                        }
                        .await;
                        let retry = result.as_ref().err().is_some_and(|err| {
                            matches!(
                                err.code(),
                                tonic::Code::Unavailable | tonic::Code::DeadlineExceeded
                            )
                        });
                        if !retry || attempt == 2 {
                            break;
                        }
                        log(
                            &ctx,
                            Severity::Debug,
                            "publish_create",
                            "retrying creation metadata",
                            &node,
                            Some(&peer),
                            None,
                        );
                        tokio::time::sleep(Duration::from_millis(250 * (attempt + 1))).await;
                    }
                    log(
                        &ctx,
                        if result.is_ok() {
                            Severity::Debug
                        } else {
                            Severity::Warning
                        },
                        "publish_create",
                        if result.is_ok() {
                            "creation metadata published"
                        } else {
                            "creation metadata publication failed"
                        },
                        &node,
                        Some(&peer),
                        None,
                    );
                });
            }
            while tasks.join_next().await.is_some() {}
        }
    });
    add_tx
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{FsNode, StoreApi};

    fn file(path: &str) -> PublishedEntry {
        PublishedEntry {
            path: path.into(),
            attr: Some(crate::punk_fs::FileAttr {
                guid: uuid::Uuid::new_v4().to_string(),
                kind: FileKind::File as i32,
                ..Default::default()
            }),
        }
    }

    #[test]
    fn metadata_validation_rejects_bad_batches_before_mutation() {
        let dir = tempfile::tempdir().unwrap();
        let backing = Arc::new(Backing::open(dir.path(), "self").unwrap());
        let peers = vec![("peer".to_owned(), "http://127.0.0.1:1".to_owned())];
        let store = Arc::new(
            Store::new_with_local(
                &peers,
                FsNode {
                    node_id: "self".into(),
                },
            )
            .unwrap(),
        );
        let control = Control::new(backing, store.clone(), &peers);
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let bad_peer = control
                .publish_create(Request::new(PublishCreateRequest {
                    node_id: "other".into(),
                    entries: vec![file("/good")],
                }))
                .await
                .unwrap_err();
            assert_eq!(bad_peer.code(), tonic::Code::PermissionDenied);
            let bad_path = control
                .handshake(Request::new(HandshakeRequest {
                    node_id: "peer".into(),
                    entries: vec![file("/good"), file("/../escape")],
                    listen_addr: String::new(),
                }))
                .await
                .unwrap_err();
            assert_eq!(bad_path.code(), tonic::Code::InvalidArgument);
            assert!(store.get_inode("/good").is_none());
            let missing_parent = control
                .publish_create(Request::new(PublishCreateRequest {
                    node_id: "peer".into(),
                    entries: vec![file("/missing/file")],
                }))
                .await
                .unwrap_err();
            assert_eq!(missing_parent.code(), tonic::Code::InvalidArgument);
        });
    }

    #[test]
    fn announcements_reserve_conflicts_without_overwriting_the_owner() {
        let peers = vec![
            ("a".into(), "http://127.0.0.1:1".into()),
            ("b".into(), "http://127.0.0.1:2".into()),
        ];
        let store = Store::new_with_local(
            &peers,
            FsNode {
                node_id: "self".into(),
            },
        )
        .unwrap();
        let ctx = OperationContext::new();
        let a = file("/same");
        assert_eq!(apply(&store, &ctx, "a", vec![a.clone()], false).unwrap(), 1);
        assert_eq!(apply(&store, &ctx, "a", vec![a], false).unwrap(), 0);
        assert_eq!(
            apply(&store, &ctx, "b", vec![file("/same")], false).unwrap(),
            0
        );
        assert!(store.has_conflict("/same"));
        assert_eq!(store.owner_of("/same").as_deref(), Some("a"));
    }
}
