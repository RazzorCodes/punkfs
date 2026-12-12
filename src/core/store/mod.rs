//! Coordinates filesystem operations: resolve catalog entries, then use the
//! pinned local backing or the owner's gRPC client. FUSE callbacks wait for
//! backing operations; the metadata cache queues catalog commits separately.
//!
//! Identity note: entries are identified by `guid` (the punkfs identity,
//! assigned by the server) and addressed locally by `inode` (allocated
//! here). The store is the layer that maps between the two.
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use fuser::RenameFlags;
use prost::Message;
use tokio::runtime::Runtime;
use tonic::service::interceptor::InterceptedService;
use tonic::transport::{Channel, Endpoint};

use crate::core::backing::Backing;
use crate::core::cache::metadata::{FsNode, ListingOutcome, MetadataCache};
use crate::core::types::{Access, FileAttrData, FileTimes, FsEntryKind, Stat};
use crate::core::types::{Availability, FsEntry};
use crate::grpc::Target;
use crate::punk_fs::punk_fs_client::PunkFsClient;
use crate::punk_fs::{
    self, FsyncFileRequest, GetAttrRequest, ListDirectoryRequest, ReadFileRequest, ReadLinkRequest,
    SetAttrRequest, StatFsRequest, WriteFileRequest,
};
use crate::telemetry::{Completion, OperationContext};
mod description;
mod local;
pub use description::FileDescription;
use local::Local;

#[cfg(test)]
#[path = "../../../tests/mocks/store.rs"]
pub(crate) mod mock;

/// Everything the filesystem layer can get back from a store call.
///
/// The op modules translate this into an `OpError` (and thus an errno);
/// the store itself never knows about FUSE.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StoreError {
    /// The path/inode is not known to the catalog.
    NotFound,
    /// The backend refuses the operation (policy, permissions, ...).
    NotPermitted,
    /// The operation is not supported by this backend at all.
    Unsupported(String),
    /// The node owning this entry did not answer (its identity is carried
    /// so a caller can name the culprit).
    Inaccessible(String),
    /// Anything from the transport or the server.
    Io(String),
    /// A local syscall failed with its original errno.
    Local(i32),
}

impl From<tonic::Status> for StoreError {
    fn from(status: tonic::Status) -> Self {
        if let Some(errno) = status
            .metadata()
            .get("x-punkfs-errno")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<i32>().ok())
        {
            return StoreError::Local(errno);
        }
        match status.code() {
            tonic::Code::NotFound => StoreError::NotFound,
            tonic::Code::Unavailable => StoreError::Inaccessible("unavailable".into()),
            tonic::Code::PermissionDenied => StoreError::NotPermitted,
            tonic::Code::Unimplemented => StoreError::Unsupported(status.message().to_owned()),
            tonic::Code::InvalidArgument => StoreError::Unsupported(status.message().to_owned()),
            _ => StoreError::Io(status.to_string()),
        }
    }
}

/// One child of a directory, as `readdir` needs it: the inode to report,
/// the name to show, and the kind so `ls -F`/`find` don't lie.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoreChild {
    pub inode: u64,
    pub name: String,
    pub kind: FsEntryKind,
}

/// Requested attribute changes from one `setattr` call.
///
/// `None` means "leave this alone". Times use signed seconds and optional
/// nanoseconds; the operation layer resolves `TimeOrNow`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SetattrChanges {
    pub mode: Option<u32>,
    pub uid: Option<u32>,
    pub gid: Option<u32>,
    pub size: Option<u64>,
    pub accessed_unix: Option<i64>,
    pub modified_unix: Option<i64>,
    pub accessed_nanos: Option<u32>,
    pub modified_nanos: Option<u32>,
}

/// Filesystem-wide capacity counters backing `statfs` / `df`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StatFs {
    pub blocks: u64,
    pub bfree: u64,
    pub bavail: u64,
    pub files: u64,
    pub ffree: u64,
    pub block_size: u32,
    pub name_length: u32,
    pub fragment_size: u32,
}

/// A new namespace entry on the local backing.
#[derive(Debug)]
pub enum CreateEntry {
    File { mode: u32 },
    Directory { mode: u32 },
    Special { mode: u32, rdev: u32 },
    Symlink { target: PathBuf },
}

/// The filesystem's only view of the catalog.
///
/// The op modules (`crate::filesystem::*`) take this as a trait object so
/// every method can be unit tested against a mock store without a
/// server, a runtime, or a FUSE session.
pub trait StoreApi: Send + Sync {
    /// This machine's identity, as registered with the server.
    fn node_id(&self) -> &str;

    // --- catalog -------------------------------------------------------
    /// Inode for `path`, if the catalog knows it.
    fn get_inode(&self, path: &str) -> Option<u64>;
    /// Path for `inode`, if the catalog knows it.
    fn get_path(&self, inode: u64) -> Option<String>;
    /// The whole entry (kind, metadata, path, guid) for an inode.
    fn get_entry(&self, inode: u64) -> Option<FsEntry>;
    /// Which backing node holds `path`, if the catalog knows it.
    fn owner_of(&self, path: &str) -> Option<String>;

    /// Fallible catalog reads for request handling. An unavailable on-disk
    /// catalog is not equivalent to an unknown path or inode.
    fn catalog_path_in(
        &self,
        _ctx: &OperationContext,
        path: &str,
    ) -> Result<Option<FsEntry>, StoreError> {
        Ok(self.get_inode(path).and_then(|inode| self.get_entry(inode)))
    }
    fn catalog_inode_in(
        &self,
        _ctx: &OperationContext,
        inode: u64,
    ) -> Result<Option<FsEntry>, StoreError> {
        Ok(self.get_entry(inode))
    }
    fn list_in(&self, ctx: &OperationContext, path: &str) -> Result<Vec<StoreChild>, StoreError> {
        Ok(self.get_children_in(ctx, path))
    }

    /// Whether a logical name has multiple known owners.
    fn has_conflict(&self, _path: &str) -> bool {
        false
    }
    /// The local configuration can mount with no remote backends.
    fn has_local_backing(&self) -> bool {
        false
    }

    // --- metadata ------------------------------------------------------
    fn get_xattr_in(
        &self,
        _ctx: &OperationContext,
        _path: &str,
        _name: &[u8],
    ) -> Result<Vec<u8>, StoreError> {
        Err(StoreError::Unsupported("xattr".into()))
    }
    fn list_xattr_in(&self, _ctx: &OperationContext, _path: &str) -> Result<Vec<u8>, StoreError> {
        Err(StoreError::Unsupported("xattr".into()))
    }
    fn set_xattr_in(
        &self,
        _ctx: &OperationContext,
        _path: &str,
        _name: &[u8],
        _value: &[u8],
        _flags: i32,
    ) -> Result<(), StoreError> {
        Err(StoreError::Unsupported("xattr".into()))
    }
    fn remove_xattr_in(
        &self,
        _ctx: &OperationContext,
        _path: &str,
        _name: &[u8],
    ) -> Result<(), StoreError> {
        Err(StoreError::Unsupported("xattr".into()))
    }

    // --- namespace mutation --------------------------------------------
    /// Create on the local backing. Client-only stores have no creation RPC.
    fn create_in(
        &self,
        _ctx: &OperationContext,
        _path: &str,
        entry: CreateEntry,
    ) -> Result<u64, StoreError> {
        Err(match entry {
            CreateEntry::File { .. } | CreateEntry::Directory { .. } => {
                StoreError::Local(libc::ENOSYS)
            }
            _ => StoreError::NotPermitted,
        })
    }

    fn ensure_listed_in(&self, ctx: &OperationContext, dir: &str) -> Result<(), StoreError>;
    /// Mutations must not rely on a cached browsing snapshot.
    fn ensure_listed_direct_in(&self, ctx: &OperationContext, dir: &str) -> Result<(), StoreError> {
        self.ensure_listed_in(ctx, dir)
    }
    fn list_direct_in(
        &self,
        ctx: &OperationContext,
        path: &str,
    ) -> Result<Vec<StoreChild>, StoreError> {
        self.ensure_listed_direct_in(ctx, path)?;
        Ok(self.get_children_in(ctx, path))
    }
    fn fresh_attr_in(
        &self,
        _ctx: &OperationContext,
        _path: &str,
    ) -> Result<Option<FileAttrData>, StoreError> {
        Ok(None)
    }
    /// Fence and invalidate browsing metadata after a successful descriptor mutation.
    fn mutation_inode_in(&self, _ctx: &OperationContext, _inode: u64) {}
    fn get_children_in(&self, ctx: &OperationContext, path: &str) -> Vec<StoreChild>;
    fn readlink_in(&self, _ctx: &OperationContext, _path: &str) -> Result<Vec<u8>, StoreError> {
        Err(StoreError::Unsupported("readlink".into()))
    }
    fn create_file_in(
        &self,
        _ctx: &OperationContext,
        _path: &str,
        _mode: u32,
        _flags: i32,
    ) -> Result<(u64, FileDescription), StoreError> {
        Err(StoreError::Local(libc::ENOSYS))
    }
    fn open_file_in(
        &self,
        _ctx: &OperationContext,
        _inode: u64,
        _flags: i32,
    ) -> Result<FileDescription, StoreError> {
        Err(StoreError::Local(libc::ENOSYS))
    }
    fn read_in(
        &self,
        ctx: &OperationContext,
        path: &str,
        offset: u64,
        size: u32,
    ) -> Result<Vec<u8>, StoreError>;
    fn write_in(
        &self,
        ctx: &OperationContext,
        path: &str,
        offset: u64,
        data: &[u8],
    ) -> Result<u32, StoreError>;
    fn fsync_in(
        &self,
        ctx: &OperationContext,
        path: &str,
        datasync: bool,
    ) -> Result<(), StoreError>;
    fn setattr_in(
        &self,
        ctx: &OperationContext,
        path: &str,
        changes: SetattrChanges,
    ) -> Result<FileAttrData, StoreError>;
    fn refresh_in(&self, ctx: &OperationContext, path: &str) -> Result<FileAttrData, StoreError>;
    fn statfs_in(&self, ctx: &OperationContext) -> Result<StatFs, StoreError>;
    fn unlink_in(&self, ctx: &OperationContext, path: &str) -> Result<(), StoreError>;
    fn rmdir_in(&self, ctx: &OperationContext, path: &str) -> Result<(), StoreError>;
    fn rename_in(
        &self,
        ctx: &OperationContext,
        old: &str,
        new: &str,
        flags: RenameFlags,
    ) -> Result<(), StoreError>;
}

/// Best-effort invalidation hint for one open, scoped to the owner that issued the GUID.
#[derive(Clone, Debug)]
pub struct RemoteChange {
    pub owner_node: String,
    pub change: punk_fs::FileChange,
}

pub struct Store {
    changes: tokio::sync::broadcast::Sender<RemoteChange>,
    work_application: Arc<crate::grpc::work::Application>,
    // Lazily constructed only by standalone clients and compatibility helpers.
    work_hub: std::sync::OnceLock<Arc<jackrabbit::work::WorkHub>>,
    work_id: String,
    pub(crate) control: std::sync::OnceLock<Arc<crate::fleet::jackrabbit::Mesh>>,
    metadata_cache: Mutex<MetadataCache>,
    // Fence in-flight listings against catalog changes applied since they started.
    peer_generation: Mutex<HashMap<String, u64>>,
    listed: Mutex<HashSet<String>>, // directories already fetched from the server
    rt: Arc<Runtime>,
    /// One connection per backing node, in stable merge order.
    nodes: std::sync::RwLock<Vec<Arc<NodeConn>>>,
    peer_db: Option<Arc<crate::db::persistent::PersistentDb>>,
    node: FsNode, // where am i running right now
    /// Paths contributed by more than one node in the last listing.
    conflicts: Mutex<HashSet<String>>,
    local_node_enabled: bool,
    local: Option<Arc<Local>>,
}

type DataClient = PunkFsClient<InterceptedService<Channel, Target>>;

struct RpcEvent<'a> {
    ctx: &'a OperationContext,
    op: &'static str,
    node: &'a str,
    peer: &'a str,
    path: Option<&'a str>,
    guid: Option<&'a str>,
}

impl<'a> RpcEvent<'a> {
    fn new(
        ctx: &'a OperationContext,
        op: &'static str,
        node: &'a str,
        peer: &'a str,
        path: Option<&'a str>,
    ) -> Self {
        Self {
            ctx,
            op,
            node,
            peer,
            path,
            guid: None,
        }
    }

    fn with_guid(mut self, guid: &'a str) -> Self {
        self.guid = Some(guid);
        self
    }

    fn finish(
        &self,
        completion: Completion,
        result: &'static str,
        bytes: Option<u64>,
        code: Option<tonic::Code>,
    ) {
        completion.finish(
            self.ctx,
            "rpc_client",
            self.op,
            self.node,
            result,
            |event| {
                event.peer_node = Some(self.peer.into());
                event.path = self.path.map(str::to_owned);
                event.guid = self.guid.map(str::to_owned);
                event.bytes = bytes;
                event.grpc_code = code;
            },
        );
    }
}

// A dropped in-flight RPC is neither a success nor a transport error. In
// particular, the listing fanout deadline aborts requests still on the wire.
struct RpcCompletion<'a> {
    timer: Option<Completion>,
    event: RpcEvent<'a>,
}

impl Drop for RpcCompletion<'_> {
    fn drop(&mut self) {
        if let Some(timer) = self.timer.take() {
            self.event.finish(timer, "cancelled", None, None);
        }
    }
}

async fn rpc<T>(
    future: impl Future<Output = Result<tonic::Response<T>, tonic::Status>>,
    timer: Option<Completion>,
    event: RpcEvent<'_>,
    bytes: impl FnOnce(&T) -> Option<u64>,
) -> Result<tonic::Response<T>, tonic::Status> {
    let mut completion = RpcCompletion { timer, event };
    let response = future.await;
    if let Some(timer) = completion.timer.take() {
        match &response {
            Ok(value) => completion
                .event
                .finish(timer, "ok", bytes(value.get_ref()), None),
            Err(status) => completion
                .event
                .finish(timer, "error", None, Some(status.code())),
        }
    }
    response
}

/// A backing node's route and when it last answered.
struct NodeConn {
    // Only needed by a client-only store without a Jackrabbit control mesh.
    standalone_owner: std::sync::OnceLock<String>,
    node_id: String,
    url: String,
    client: DataClient,
    last_seen: Mutex<Option<SystemTime>>,
}

impl NodeConn {
    fn touch(&self) {
        *self.last_seen.lock().unwrap() = Some(SystemTime::now());
    }

    fn reachable(&self, max_age: Duration) -> bool {
        self.last_seen
            .lock()
            .unwrap()
            .and_then(|seen| SystemTime::now().duration_since(seen).ok())
            .is_some_and(|age| age <= max_age)
    }
}

impl Store {
    /// Standalone client hub. Managed nodes use the mesh's work endpoint instead.
    pub fn work_hub(&self) -> Arc<jackrabbit::work::WorkHub> {
        assert!(
            self.control.get().is_none(),
            "managed nodes use the mesh work endpoint"
        );
        self.work_hub
            .get_or_init(|| crate::grpc::work::new_hub(&self.work_id, &self.work_application))
            .clone()
    }

    pub(crate) fn work_handler(&self) -> Arc<dyn jackrabbit::work::Handler> {
        self.work_application.clone()
    }

    /// Attach the local owner service before exposing the managed node listener.
    pub fn attach_work_service(
        &self,
        service: &Arc<crate::grpc::service::PunkFsService>,
    ) -> Result<(), &'static str> {
        self.work_application.attach(service)
    }

    /// Subscribe to hints for local and remote files opened through this store.
    /// Match `change.recipient_handle` with `FileDescription::notification_handle`.
    /// Lag is explicit; this is not replay.
    pub fn subscribe_changes(&self) -> tokio::sync::broadcast::Receiver<RemoteChange> {
        self.changes.subscribe()
    }

    /// Build a store over a single backing server.
    pub fn new(server_url: &str, node: FsNode) -> Result<Self, Box<dyn std::error::Error>> {
        Self::new_nodes(&[(node.node_id.clone(), server_url.to_owned())], node)
    }

    /// Build a store over several backing servers merged into one namespace.
    ///
    /// Params:
    /// - `nodes`: `(node_id, url)` pairs. **Order is significant**: it is
    ///   the stable precedence used when two nodes claim the same name.
    /// - `local`: this machine's identity, recorded on locally-tagged
    ///   entries.
    pub fn new_nodes(
        nodes: &[(String, String)],
        local: FsNode,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        Self::new_nodes_mode(nodes, local, false)
    }

    /// Pin the local backing directory before it is covered by a FUSE mount.
    pub fn new_local(
        nodes: &[(String, String)],
        node: FsNode,
        backing_path: &Path,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let backing = Arc::new(Backing::open(backing_path, &node.node_id)?);
        backing.reject_fuse_mount()?;
        Self::new_with_backing(nodes, backing, None, None, None)
    }

    /// Pin a local backing and enable the configured persistent catalog and fast cache.
    pub fn new_local_with_cache(
        nodes: &[(String, String)],
        node: FsNode,
        backing_path: &Path,
        db_path: &Path,
        cache_ttl: Duration,
        cache_max_entries: usize,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let backing = Arc::new(Backing::open(backing_path, &node.node_id)?);
        backing.reject_fuse_mount()?;
        Self::new_with_backing(
            nodes,
            backing,
            Some(db_path),
            Some(cache_ttl),
            Some(cache_max_entries),
        )
    }

    pub(crate) fn new_with_backing(
        nodes: &[(String, String)],
        backing: Arc<Backing>,
        db_path: Option<&Path>,
        cache_ttl: Option<Duration>,
        cache_max_entries: Option<usize>,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let node_id = backing.node_id().to_owned();
        let mut seen = HashSet::new();
        if node_id.is_empty()
            || nodes.iter().any(|(id, url)| {
                id.is_empty() || url.is_empty() || id == &node_id || !seen.insert(id)
            })
        {
            return Err("peer IDs must be nonempty, unique, and different from the local ID; URLs must not be empty".into());
        }
        let mut store = Self::new_nodes_configured(
            nodes,
            FsNode { node_id },
            true,
            db_path,
            cache_ttl,
            cache_max_entries,
        )?;
        store.local = Some(Local::from_backing(backing));
        Ok(store)
    }

    pub(crate) fn set_local_publisher(&self, publisher: crate::fleet::peer::Publisher) {
        self.local
            .as_ref()
            .expect("local backing is configured")
            .set_publisher(publisher.clone());
        self.local
            .as_ref()
            .unwrap()
            .backing
            .interests
            .set_publisher(publisher);
    }

    pub(crate) fn owner_path_hint(
        &self,
        ctx: &OperationContext,
        guid: &str,
    ) -> std::io::Result<Option<String>> {
        self.metadata_cache
            .lock()
            .unwrap()
            .try_lookup_guid(Some(ctx), self.node_id(), guid)
            .map(|entry| entry.map(|e| e.path))
            .map_err(std::io::Error::other)
    }

    fn check_conflict(&self, path: &str) -> Result<(), StoreError> {
        if self.has_conflict(path) {
            Err(StoreError::Local(libc::EIO))
        } else {
            Ok(())
        }
    }

    fn local_for(&self, ctx: &OperationContext, path: &str) -> Result<Option<&Local>, StoreError> {
        self.check_conflict(path)?;
        let Some(local) = self.local.as_deref() else {
            return Ok(None);
        };
        Ok((self.node_of(ctx, path)? == self.node.node_id).then_some(local))
    }

    fn new_nodes_mode(
        nodes: &[(String, String)],
        local: FsNode,
        local_node_enabled: bool,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        Self::new_nodes_configured(nodes, local, local_node_enabled, None, None, None)
    }

    fn new_nodes_configured(
        nodes: &[(String, String)],
        local: FsNode,
        local_node_enabled: bool,
        db_path: Option<&std::path::Path>,
        cache_ttl: Option<Duration>,
        cache_max_entries: Option<usize>,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()?;

        // Legacy Store::new historically uses the owner's ID as its local ID.
        // Its client-only hub needs a distinct identity for the work handshake.
        let work_id = if !local_node_enabled && nodes.iter().any(|(id, _)| id == &local.node_id) {
            format!("punkfs-client-{}", uuid::Uuid::new_v4())
        } else {
            local.node_id.clone()
        };

        // connect_lazy doesn't fail if the server is down; the first RPC
        // connects. It needs a runtime context, hence enter().
        let conns = {
            let _guard = rt.enter();
            nodes
                .iter()
                .map(|(node_id, url)| {
                    let channel = Endpoint::from_shared(url.to_owned())?
                        .connect_timeout(Duration::from_secs(2))
                        .timeout(Duration::from_secs(2))
                        .connect_lazy();
                    Ok(Arc::new(NodeConn {
                        standalone_owner: Default::default(),
                        node_id: node_id.clone(),
                        url: url.clone(),
                        client: PunkFsClient::with_interceptor(
                            channel,
                            Target::default().from_node(&work_id),
                        ),
                        last_seen: Mutex::new(None),
                    }))
                })
                .collect::<Result<Vec<_>, Box<dyn std::error::Error>>>()?
        };

        let mut metadata_cache = MetadataCache::new();
        let peer_db = if let Some(db_path) = db_path {
            let db = crate::db::open(db_path)?;
            metadata_cache.attach_db(db.clone(), cache_ttl, cache_max_entries)?;
            Some(db)
        } else {
            None
        };
        // The root is synthetic: every node answers "/" with a different
        // guid, but a mount has exactly one root. Its children resolve per
        // node normally.
        if metadata_cache.lookup_entry_by_path("/").is_none() {
            metadata_cache.upsert_entry(FsEntry {
                inode: 1,
                path: "/".to_owned(),
                guid: "/".to_owned(),
                kind: FsEntryKind::Directory,
                node_id: String::new(),
                availability: Availability::Available,
                attr: FileAttrData {
                    guid: "/".to_owned(),
                    kind: FsEntryKind::Directory,
                    ..FileAttrData::default()
                },
            });
        }
        if let Some(error) = metadata_cache.persistence_error() {
            return Err(std::io::Error::other(format!(
                "persistent metadata initialization failed: {error}"
            ))
            .into());
        }
        if local_node_enabled {
            metadata_cache.set_local_node(local.node_id.clone());
        }

        let changes = tokio::sync::broadcast::channel(128).0;
        let work_application = crate::grpc::work::Application::new(changes.clone());
        Ok(Store {
            metadata_cache: Mutex::new(metadata_cache),
            changes,
            work_application,
            work_hub: Default::default(),
            work_id,
            peer_generation: Mutex::new(HashMap::new()),
            listed: Mutex::new(HashSet::new()),
            rt: Arc::new(rt),
            nodes: std::sync::RwLock::new(conns),
            peer_db,
            node: local,
            conflicts: Mutex::new(HashSet::new()),
            local_node_enabled,
            control: Default::default(),
            local: None,
        })
    }

    pub(crate) fn validate_owner_rename_in(
        &self,
        ctx: &OperationContext,
        old: &str,
        new: &str,
        owner: &str,
    ) -> Result<(), StoreError> {
        Self::check_rename_owner(
            &mut self.metadata_cache.lock().unwrap(),
            ctx,
            old,
            new,
            owner,
        )
    }

    fn check_rename_owner(
        cache: &mut MetadataCache,
        ctx: &OperationContext,
        old: &str,
        new: &str,
        owner: &str,
    ) -> Result<(), StoreError> {
        if cache
            .owner_rename_allowed(ctx, old, new, owner)
            .map_err(StoreError::Io)?
        {
            Ok(())
        } else {
            Err(StoreError::Local(libc::EXDEV))
        }
    }

    pub(crate) fn flush_catalog(&self) -> Result<(), StoreError> {
        self.metadata_cache
            .lock()
            .unwrap()
            .flush()
            .map_err(StoreError::Io)
    }

    fn check_persistence(cache: &MetadataCache) -> Result<(), StoreError> {
        match cache.persistence_error() {
            Some(error) => Err(StoreError::Io(format!(
                "persistent metadata unavailable: {error}"
            ))),
            None => Ok(()),
        }
    }

    fn check_admission(cache: &MetadataCache) -> Result<(), StoreError> {
        cache.admission_error().map_or(Ok(()), |error| {
            Err(StoreError::Io(format!(
                "persistent metadata unavailable: {error}"
            )))
        })
    }

    /// Reconcile a full owner snapshot into `redb` + memory (startup local scan
    /// and peer handshake). Removes any non-directory entries owned by `owner_id`
    /// that are absent from `snapshot`.
    pub(crate) fn reconcile_owner_snapshot_in(
        &self,
        ctx: &OperationContext,
        owner_id: &str,
        snapshot: Vec<FsEntry>,
    ) -> Result<usize, StoreError> {
        // A listing started before this snapshot must not overwrite it after
        // the snapshot is applied. Match the lock order used by publications.
        let mut generations = self.peer_generation.lock().unwrap();
        let generation = generations.entry(owner_id.to_owned()).or_default();
        *generation = generation.wrapping_add(1);
        let mut cache = self.metadata_cache.lock().unwrap();
        Self::check_persistence(&cache)?;
        if cache.is_persistent() {
            let (count, conflicts) = cache
                .reconcile_persistent_snapshot(ctx, owner_id, snapshot)
                .map_err(StoreError::Io)?;
            drop(cache);
            if !conflicts.is_empty() {
                self.conflicts.lock().unwrap().extend(conflicts);
            }
            return Ok(count);
        }
        let mut conflicts = Vec::new();
        let mut accepted = 0usize;
        let entries_to_apply = snapshot;

        let present: HashSet<String> = entries_to_apply.iter().map(|e| e.path.clone()).collect();
        cache.entries.retain(|e| {
            !(e.node_id == owner_id
                && e.kind != FsEntryKind::Directory
                && !present.contains(&e.path))
        });

        for entry in entries_to_apply {
            if let Some(known) = cache.lookup_entry_by_path(&entry.path)
                && known.node_id != owner_id
            {
                if known.kind == FsEntryKind::Directory && entry.kind == FsEntryKind::Directory {
                    continue;
                }
                conflicts.push(entry.path.clone());
                continue;
            }
            cache.upsert_entry_in(ctx, entry);
            Self::check_persistence(&cache)?;
            accepted += 1;
        }
        drop(cache);
        if !conflicts.is_empty() {
            self.conflicts.lock().unwrap().extend(conflicts);
        }
        Ok(accepted)
    }

    /// How long a node may stay silent before its entries are treated as
    /// inaccessible. Overridable through the environment for tests.
    fn reachability_window() -> Duration {
        std::env::var("PUNKFS_NODE_TIMEOUT_MS")
            .ok()
            .and_then(|v| v.parse().ok())
            .map(Duration::from_millis)
            .unwrap_or(Duration::from_secs(5))
    }

    /// The connection owning `node_id`.
    fn conn_for(&self, node_id: &str) -> Result<Arc<NodeConn>, StoreError> {
        self.nodes
            .read()
            .unwrap()
            .iter()
            .find(|n| n.node_id == node_id)
            .cloned()
            .ok_or_else(|| StoreError::Io(format!("unknown node {node_id}")))
    }

    pub(crate) fn peer_ids(&self) -> Result<Vec<String>, redb::Error> {
        self.peer_db
            .as_ref()
            .map_or(Ok(Vec::new()), |db| db.peer_ids())
    }

    pub(crate) fn remember_peer(&self, id: &str) -> Result<(), redb::Error> {
        self.peer_db
            .as_ref()
            .map_or(Ok(()), |db| db.remember_peer(id))
    }

    pub(crate) fn remove_peer(&self, id: &str) {
        let mut generations = self.peer_generation.lock().unwrap();
        let mut nodes = self.nodes.write().unwrap();
        if let Some(index) = nodes.iter().position(|node| node.node_id == id) {
            nodes.remove(index);
            let generation = generations.entry(id.to_owned()).or_default();
            *generation = generation.wrapping_add(1);
            self.metadata_cache.lock().unwrap().invalidate_all_fresh();
        }
    }

    pub(crate) fn set_peer(
        &self,
        node_id: &str,
        url: &str,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let _guard = self.rt.enter();
        let channel = Endpoint::from_shared(url.to_owned())?
            .connect_timeout(Duration::from_secs(2))
            .timeout(Duration::from_secs(2))
            .connect_lazy();
        let conn = Arc::new(NodeConn {
            standalone_owner: Default::default(),
            node_id: node_id.to_owned(),
            url: url.to_owned(),
            client: PunkFsClient::with_interceptor(
                channel,
                Target::new(node_id).from_node(self.node_id()),
            ),
            last_seen: Mutex::new(None),
        });
        let mut generations = self.peer_generation.lock().unwrap();
        let mut nodes = self.nodes.write().unwrap();
        if let Some(existing) = nodes.iter_mut().find(|n| n.node_id == node_id) {
            if existing.url == url {
                return Ok(());
            }
            *existing = conn;
        } else {
            nodes.push(conn);
        }
        let generation = generations.entry(node_id.to_owned()).or_default();
        *generation = generation.wrapping_add(1);
        self.metadata_cache.lock().unwrap().invalidate_all_fresh();
        Ok(())
    }

    /// Paths the last listing found claimed by more than one node.
    ///
    /// Exposed so a caller (or a test) can tell that a merge was
    /// ambiguous instead of trusting whichever entry won.
    pub fn conflicts(&self) -> Vec<String> {
        let mut known: Vec<String> = self.conflicts.lock().unwrap().iter().cloned().collect();
        known.sort();
        known
    }

    /// Which node owns `path`.
    fn node_of(&self, ctx: &OperationContext, path: &str) -> Result<String, StoreError> {
        if let Some(entry) = self.catalog_path_in(ctx, path)? {
            return Ok(entry.node_id);
        }
        // Legacy remote-only clients historically probed their first server
        // for unknown paths. A combined node must never guess an owner.
        if self.local_node_enabled {
            return Err(StoreError::NotFound);
        }
        self.nodes
            .read()
            .unwrap()
            .first()
            .map(|node| node.node_id.clone())
            .ok_or_else(|| StoreError::Io("no backing nodes configured".into()))
    }

    /// Standalone data clients have no control plane; keep their normal gRPC behavior.
    fn can_contact(&self, conn: &NodeConn) -> bool {
        self.control
            .get()
            .is_none_or(|mesh| mesh.reachable(&conn.node_id, &conn.url))
    }

    /// The connection that should serve `path`.
    fn client_for(
        &self,
        ctx: &OperationContext,
        path: &str,
    ) -> Result<(String, DataClient), StoreError> {
        let node_id = self.node_of(ctx, path)?;
        let conn = self.conn_for(&node_id)?;
        if !self.can_contact(&conn) {
            return Err(StoreError::Inaccessible(node_id));
        }
        Ok((node_id, conn.client.clone()))
    }

    /// Ask every node to list `dir`, concurrently, and reconcile the union.
    ///
    /// Partial failure is normal: a node that does not answer contributes
    /// [`ListingOutcome::Unreachable`] and keeps its cached entries.
    fn fetch_listing(
        &self,
        ctx: &OperationContext,
        dir: &str,
        force: bool,
    ) -> Result<Option<HashMap<String, u64>>, StoreError> {
        if !force && self.listed.lock().unwrap().contains(dir) {
            return Ok(None);
        }

        let started = Instant::now();
        let mut outcomes: Vec<(String, ListingOutcome)> = Vec::new();
        let observed_generations = self.peer_generation.lock().unwrap().clone();

        // Fetch in parallel under per-RPC deadlines. Preserve configuration
        // order when applying the outcomes so merging is deterministic.
        let nodes = self.nodes.read().unwrap().clone();
        let answers = self.rt.block_on(async {
            let mut tasks = tokio::task::JoinSet::new();
            let permits = std::sync::Arc::new(tokio::sync::Semaphore::new(16));
            for (index, conn) in nodes.iter().enumerate() {
                // Leave the answer as None: reconciliation retains the owner's cached names.
                if !self.can_contact(conn) {
                    continue;
                }
                let mut client = conn.client.clone();
                let request = ctx.request(ListDirectoryRequest { path: dir.into() });
                let request_ctx = ctx.clone();
                let caller = self.node.node_id.clone();
                let peer = conn.node_id.clone();
                let permits = permits.clone();
                tasks.spawn(async move {
                    let _permit = permits.acquire().await.expect("semaphore remains open");
                    let completion = Completion::start();
                    let event_path = completion.as_ref().map(|_| request.get_ref().path.clone());
                    let answer = rpc(
                        client.list_directory(request),
                        completion,
                        RpcEvent::new(
                            &request_ctx,
                            "list_directory",
                            &caller,
                            &peer,
                            event_path.as_deref(),
                        ),
                        |response| Some(response.encoded_len() as u64),
                    )
                    .await;
                    (index, answer)
                });
            }
            let mut answers: Vec<_> = (0..nodes.len()).map(|_| None).collect();
            let deadline = tokio::time::Instant::now() + Duration::from_millis(2500);
            while let Ok(Some(result)) = tokio::time::timeout_at(deadline, tasks.join_next()).await
            {
                if let Ok((index, answer)) = result {
                    answers[index] = Some(answer);
                }
            }
            tasks.abort_all();
            answers
        });
        let network_duration = started.elapsed();
        let reconciliation_started = Instant::now();

        for (conn, answer) in nodes.iter().zip(answers) {
            match answer {
                Some(Ok(resp)) => {
                    let advertised = &resp.get_ref().owner_node;
                    if self.control.get().is_none()
                        && !advertised.is_empty()
                        && (advertised.len() > 256
                            || conn.standalone_owner.get_or_init(|| advertised.clone())
                                != advertised)
                    {
                        outcomes.push((conn.node_id.clone(), ListingOutcome::Unreachable));
                        continue;
                    }
                    conn.touch();
                    let children = resp
                        .into_inner()
                        .entries
                        .into_iter()
                        .map(|e| {
                            let full = join(dir, &e.name);
                            entry_from_attr(0, &full, e.attr.unwrap_or_default(), &conn.node_id)
                        })
                        .collect::<Vec<_>>();
                    outcomes.push((conn.node_id.clone(), ListingOutcome::Answered(children)));
                }
                Some(Err(status)) if status.code() == tonic::Code::NotFound => {
                    // A reachable owner without this directory contributes no
                    // children; do not retain its previous listing as offline.
                    conn.touch();
                    outcomes.push((conn.node_id.clone(), ListingOutcome::Missing));
                }
                Some(Err(_)) | None => {
                    outcomes.push((conn.node_id.clone(), ListingOutcome::Unreachable));
                }
            }
        }

        // Lock only after the network calls are done.
        // No configured remote nodes is normal in local-passthrough mode.
        if outcomes.is_empty() && self.local_node_enabled {
            return Ok(Some(HashMap::new()));
        }
        let mut generations = self.peer_generation.lock().unwrap();
        outcomes.retain(|(node, _)| {
            generations.get(node).copied().unwrap_or(0)
                == observed_generations.get(node).copied().unwrap_or(0)
        });
        let any_answered = outcomes.iter().any(|(_, outcome)| {
            matches!(
                outcome,
                ListingOutcome::Answered(_) | ListingOutcome::Missing
            )
        });
        let complete = outcomes.len() == nodes.len()
            && outcomes
                .iter()
                .all(|(_, outcome)| !matches!(outcome, ListingOutcome::Unreachable));
        let answered = outcomes
            .iter()
            .filter(|(_, outcome)| matches!(outcome, ListingOutcome::Answered(_)))
            .count();
        let missing = outcomes
            .iter()
            .filter(|(_, outcome)| matches!(outcome, ListingOutcome::Missing))
            .count();
        let unreachable = outcomes
            .iter()
            .filter(|(_, outcome)| matches!(outcome, ListingOutcome::Unreachable))
            .count();
        let entries = outcomes
            .iter()
            .map(|(_, outcome)| match outcome {
                ListingOutcome::Answered(children) => children.len(),
                _ => 0,
            })
            .sum::<usize>();
        let mut cache = self.metadata_cache.lock().unwrap();
        Self::check_persistence(&cache)?;
        for (node, outcome) in &outcomes {
            if matches!(
                outcome,
                ListingOutcome::Answered(_) | ListingOutcome::Missing
            ) {
                let generation = generations.entry(node.clone()).or_default();
                *generation = generation.wrapping_add(1);
            }
        }
        let conflicts = cache.reconcile_from_in(ctx, dir, outcomes);
        Self::check_admission(&cache)?;
        let validated = complete.then(|| {
            nodes
                .iter()
                .map(|node| {
                    (
                        node.node_id.clone(),
                        generations.get(&node.node_id).copied().unwrap_or(0),
                    )
                })
                .collect()
        });
        drop(cache);
        {
            let mut known = self.conflicts.lock().unwrap();
            known.retain(|path| parent_of(path) != dir);
            known.extend(conflicts);
        }
        drop(generations);

        if let Some(logger) = crate::telemetry::global()
            .filter(|logger| logger.enabled(crate::telemetry::Severity::Info))
        {
            let mut event = crate::telemetry::Event::new(
                crate::telemetry::Severity::Info,
                "store.listing",
                "peer directory refresh completed",
            );
            event.operation = Some("refresh".into());
            event.fields.insert("path".into(), serde_json::json!(dir));
            event
                .fields
                .insert("node".into(), serde_json::json!(self.node_id()));
            event
                .fields
                .insert("peer_count".into(), serde_json::json!(nodes.len()));
            event
                .fields
                .insert("answered".into(), serde_json::json!(answered));
            event
                .fields
                .insert("missing".into(), serde_json::json!(missing));
            event
                .fields
                .insert("unreachable".into(), serde_json::json!(unreachable));
            event.fields.insert(
                "superseded".into(),
                serde_json::json!(nodes.len() - answered - missing - unreachable),
            );
            event
                .fields
                .insert("entries".into(), serde_json::json!(entries));
            event
                .fields
                .insert("complete".into(), serde_json::json!(complete));
            event.fields.insert(
                "duration_us".into(),
                serde_json::json!(started.elapsed().as_micros().min(u64::MAX as u128) as u64),
            );
            event.fields.insert(
                "peer_wait_us".into(),
                serde_json::json!(network_duration.as_micros().min(u64::MAX as u128) as u64),
            );
            event.fields.insert(
                "reconciliation_us".into(),
                serde_json::json!(
                    reconciliation_started
                        .elapsed()
                        .as_micros()
                        .min(u64::MAX as u128) as u64
                ),
            );
            logger.emit_in(ctx, event);
        }
        if any_answered {
            self.listed.lock().unwrap().insert(dir.to_owned());
            Ok(validated)
        } else {
            Err(StoreError::Io("no backing node answered".into()))
        }
    }

    /// A notification is a hint, not a mutation. Fence older in-flight pulls;
    /// the next access pulls current data even if the last hint was lost.
    pub(crate) fn peer_changed(&self, owner: &str, path: &str) {
        let mut generations = self.peer_generation.lock().unwrap();
        let generation = generations.entry(owner.to_string()).or_default();
        *generation = generation.wrapping_add(1);
        self.invalidate(&parent_of(path));
    }

    pub(crate) fn peer_modified(
        &self,
        ctx: &OperationContext,
        owner: &str,
        guid: &str,
    ) -> Option<String> {
        // Fence an older pull even if this GUID is not in our cache yet.
        {
            let mut generations = self.peer_generation.lock().unwrap();
            let generation = generations.entry(owner.to_owned()).or_default();
            *generation = generation.wrapping_add(1);
        }
        let path = self
            .metadata_cache
            .lock()
            .unwrap()
            .try_lookup_guid(Some(ctx), owner, guid)
            .ok()
            .flatten()
            .map(|entry| entry.path);
        let dir = path.map(|path| parent_of(&path));
        if let Some(dir) = &dir {
            self.invalidate(dir);
        }
        dir
    }

    pub(crate) fn refresh_peer_directory(
        &self,
        ctx: &OperationContext,
        dir: &str,
    ) -> Result<(), StoreError> {
        self.fetch_listing(ctx, dir, true).map(|_| ())
    }

    /// Forget a cached directory so the next access refetches it.
    fn invalidate(&self, dir: &str) {
        self.listed.lock().unwrap().remove(dir);
        self.metadata_cache
            .lock()
            .unwrap()
            .invalidate_fresh_directory(dir);
    }

    /// Fetch one entry's attributes from the node that owns it.
    fn getattr(
        &self,
        ctx: &OperationContext,
        path: &str,
    ) -> Result<(String, FileAttrData), StoreError> {
        let (node_id, mut client) = self.client_for(ctx, path)?;
        let resp = self.rt.block_on(rpc(
            client.get_attr(ctx.request(GetAttrRequest {
                path: path.to_owned(),
                ..Default::default()
            })),
            Completion::start(),
            RpcEvent::new(ctx, "get_attr", self.node_id(), &node_id, Some(path)),
            |_| None,
        ))?;
        self.conn_for(&node_id)?.touch();
        Ok((
            node_id,
            attr_from_proto(resp.into_inner().attr.unwrap_or_default()),
        ))
    }

    fn owner_generation(&self, owner: &str) -> u64 {
        self.peer_generation
            .lock()
            .unwrap()
            .get(owner)
            .copied()
            .unwrap_or(0)
    }

    pub(super) fn fence_owner_change(&self, path: &str, owner: &str) -> u64 {
        let mut generations = self.peer_generation.lock().unwrap();
        let generation = generations.entry(owner.to_owned()).or_default();
        *generation = generation.wrapping_add(1);
        let current = *generation;
        self.metadata_cache
            .lock()
            .unwrap()
            .invalidate_fresh_directory(&parent_of(path));
        current
    }

    pub(super) fn store_attr_checked(
        &self,
        ctx: &OperationContext,
        path: &str,
        expected: Option<&FsEntry>,
        owner: &str,
        generation: u64,
        attr: &FileAttrData,
        started: Instant,
    ) -> Result<bool, StoreError> {
        let generations = self.peer_generation.lock().unwrap();
        if generations.get(owner).copied().unwrap_or(0) != generation {
            if let Some(logger) = crate::telemetry::global() {
                let mut event = crate::telemetry::Event::new(
                    crate::telemetry::Severity::Debug,
                    "metadata_cache",
                    "attribute refresh superseded by newer work",
                );
                event.operation = Some("attribute_refresh".into());
                logger.emit_in(ctx, event);
            }
            return Ok(false);
        }
        self.store_attr(ctx, path, expected, owner, attr.clone())?;
        self.metadata_cache
            .lock()
            .unwrap()
            .mark_attribute_fresh(path, attr, started);
        Ok(true)
    }

    /// Store the attributes the server just reported for `path`.
    ///
    /// Ownership is preserved from the existing entry when we know it,
    /// so a refresh cannot silently re-home a file onto the local node.
    fn store_attr(
        &self,
        ctx: &OperationContext,
        path: &str,
        expected: Option<&FsEntry>,
        owner: &str,
        attr: FileAttrData,
    ) -> Result<(), StoreError> {
        let mut tree = self.metadata_cache.lock().unwrap();
        Self::check_persistence(&tree)?;
        let existing = tree
            .try_lookup_by_path(Some(ctx), path)
            .map_err(StoreError::Io)?;
        // A refresh is not an upsert of a new name. If deletion, rename or
        // replacement won the race with this RPC, do not publish stale metadata.
        let Some(existing) = existing.filter(|entry| {
            entry.node_id == owner
                && expected.is_some_and(|old| {
                    old.inode == entry.inode && old.guid == entry.guid && old.node_id == owner
                })
        }) else {
            return Ok(());
        };
        tree.upsert_entry_in(
            ctx,
            FsEntry {
                inode: existing.inode,
                path: path.to_owned(),
                guid: attr.guid.clone(),
                kind: attr.kind,
                node_id: existing.node_id,
                availability: Availability::Available,
                attr,
            },
        );
        Self::check_admission(&tree)
    }
}

fn store_child(entry: FsEntry) -> StoreChild {
    StoreChild {
        inode: entry.inode,
        name: entry.path.rsplit('/').next().unwrap_or("").to_owned(),
        kind: entry.kind,
    }
}

/// The containing directory of a catalog path.
fn parent_of(path: &str) -> String {
    match path.rsplit_once('/') {
        Some((head, _)) if !head.is_empty() => head.to_owned(),
        _ => "/".to_owned(),
    }
}

/// Join a directory and a child name into a catalog path.
fn join(dir: &str, name: &str) -> String {
    if dir == "/" {
        format!("/{name}")
    } else {
        format!("{}/{name}", dir.trim_end_matches('/'))
    }
}

fn kind_from_proto(kind: i32) -> FsEntryKind {
    match punk_fs::FileKind::try_from(kind) {
        Ok(punk_fs::FileKind::Directory) => FsEntryKind::Directory,
        Ok(punk_fs::FileKind::Symlink) => FsEntryKind::Link,
        Ok(punk_fs::FileKind::File) => FsEntryKind::File,
        Ok(punk_fs::FileKind::Fifo) => FsEntryKind::Fifo,
        Ok(punk_fs::FileKind::Socket) => FsEntryKind::Socket,
        Ok(punk_fs::FileKind::BlockDevice) => FsEntryKind::BlockDevice,
        Ok(punk_fs::FileKind::CharDevice) => FsEntryKind::CharDevice,
        _ => FsEntryKind::Unknown,
    }
}

fn attr_from_proto(attr: punk_fs::FileAttr) -> FileAttrData {
    let times = attr.times.unwrap_or_default();
    let access = attr.access.unwrap_or_default();
    let stat = attr.stat.unwrap_or_default();

    FileAttrData {
        guid: attr.guid,
        kind: kind_from_proto(attr.kind),
        times: {
            let time = |secs: i64, nanos: u32| {
                let base = if secs >= 0 {
                    std::time::UNIX_EPOCH.checked_add(std::time::Duration::from_secs(secs as u64))
                } else {
                    std::time::UNIX_EPOCH
                        .checked_sub(std::time::Duration::from_secs(secs.unsigned_abs()))
                };
                base.and_then(|t| t.checked_add(std::time::Duration::from_nanos(nanos as u64)))
                    .unwrap_or(std::time::UNIX_EPOCH)
            };
            FileTimes {
                accessed: time(times.accessed_unix, times.accessed_nanos),
                modified: time(times.modified_unix, times.modified_nanos),
                changed: time(times.changed_unix, times.changed_nanos),
                created: time(times.created_unix, times.created_nanos),
            }
        },
        access: Access {
            mode: access.mode as u16,
            uid: access.uid,
            gid: access.gid,
        },
        stat: Stat {
            size: stat.size,
            blocks: stat.blocks as u32,
            block_size: stat.block_size as u16,
            rdev: stat.rdev,
            nlink: stat.nlink,
            flags: stat.flags,
        },
    }
}

/// Build a catalog entry from a server-reported attribute message.
pub(crate) fn entry_from_attr(
    inode: u64,
    path: &str,
    attr: punk_fs::FileAttr,
    node_id: &str,
) -> FsEntry {
    let attr = attr_from_proto(attr);
    FsEntry {
        inode,
        path: path.to_owned(),
        guid: attr.guid.clone(),
        kind: attr.kind,
        node_id: node_id.to_owned(),
        availability: Availability::Available,
        attr,
    }
}

impl Store {
    fn refresh_listing_direct(
        &self,
        ctx: &OperationContext,
        dir: &str,
        cache_result: bool,
    ) -> Result<(), StoreError> {
        let started = Instant::now();
        let remote = self.fetch_listing(ctx, dir, true);
        let local_generation = self.local_generation();
        let local_result = if let Some(local) = self.local.as_deref() {
            if let Err(error) = &remote {
                local.log(ctx, "remote_listing", &Err(error.clone()));
            }
            local.list_into(self, ctx, dir)
        } else {
            remote.as_ref().map(|_| ()).map_err(Clone::clone)
        };
        local_result?;
        if cache_result && let Ok(Some(validated)) = remote {
            let generations = self.peer_generation.lock().unwrap();
            let nodes = self.nodes.read().unwrap();
            let same_peers = nodes.len() == validated.len()
                && nodes.iter().all(|node| {
                    validated.get(&node.node_id).is_some_and(|generation| {
                        *generation == generations.get(&node.node_id).copied().unwrap_or(0)
                    })
                });
            let local_unchanged = self.local.is_none()
                || generations.get(&self.node.node_id).copied().unwrap_or(0) == local_generation;
            if same_peers && local_unchanged {
                let mut cache = self.metadata_cache.lock().unwrap();
                Self::check_persistence(&cache)?;
                cache
                    .mark_directory_fresh(ctx, dir, started)
                    .map_err(StoreError::Io)?;
            }
        }
        Ok(())
    }

    fn local_generation(&self) -> u64 {
        self.peer_generation
            .lock()
            .unwrap()
            .get(&self.node.node_id)
            .copied()
            .unwrap_or(0)
    }

    fn reconcile_local_listing(
        &self,
        ctx: &OperationContext,
        dir: &str,
        outcome: ListingOutcome,
        observed_generation: u64,
    ) -> Result<(), StoreError> {
        let generations = self.peer_generation.lock().unwrap();
        if generations.get(&self.node.node_id).copied().unwrap_or(0) != observed_generation {
            return Ok(());
        }
        let mut cache = self.metadata_cache.lock().unwrap();
        Self::check_persistence(&cache)?;
        let conflicts =
            cache.reconcile_from_in(ctx, dir, vec![(self.node.node_id.clone(), outcome)]);
        Self::check_admission(&cache)?;
        drop(cache);
        {
            let mut known = self.conflicts.lock().unwrap();
            known.retain(|path| parent_of(path) != dir);
            known.extend(conflicts);
        }
        Ok(())
    }
    fn upsert_local_in(&self, ctx: &OperationContext, entry: FsEntry) -> Result<u64, StoreError> {
        if entry.node_id != self.node.node_id {
            return Err(StoreError::NotPermitted);
        }
        let mut generations = self.peer_generation.lock().unwrap();
        let generation = generations.entry(self.node.node_id.clone()).or_default();
        *generation = generation.wrapping_add(1);
        let mut cache = self.metadata_cache.lock().unwrap();
        Self::check_persistence(&cache)?;
        let path = entry.path.clone();
        let existing = cache
            .try_lookup_by_path(Some(ctx), &path)
            .map_err(StoreError::Io)?;
        if existing.is_some_and(|existing| existing.node_id != self.node.node_id) {
            return Err(StoreError::Local(libc::EEXIST));
        }
        cache.upsert_entry_in(ctx, entry);
        Self::check_admission(&cache)?;
        cache
            .try_lookup_by_path(Some(ctx), &path)
            .map_err(StoreError::Io)?
            .map(|entry| entry.inode)
            .ok_or(StoreError::NotFound)
    }

    pub(crate) fn remove_local_in(
        &self,
        ctx: &OperationContext,
        path: &str,
    ) -> Result<(), StoreError> {
        self.after_mutation(ctx, path, &self.node.node_id)
    }

    pub(crate) fn update_local_rename_in(
        &self,
        ctx: &OperationContext,
        old: &str,
        new: &str,
        flags: RenameFlags,
    ) -> Result<(), StoreError> {
        self.after_rename(ctx, old, new, &self.node.node_id, flags)
    }
}

impl StoreApi for Store {
    fn has_conflict(&self, path: &str) -> bool {
        self.conflicts.lock().unwrap().contains(path)
    }
    fn has_local_backing(&self) -> bool {
        self.local.is_some()
    }
    fn node_id(&self) -> &str {
        &self.node.node_id
    }

    fn get_inode(&self, path: &str) -> Option<u64> {
        self.metadata_cache.lock().unwrap().lookup_inode(path)
    }

    fn get_path(&self, inode: u64) -> Option<String> {
        self.metadata_cache.lock().unwrap().lookup_path(inode)
    }

    fn get_entry(&self, inode: u64) -> Option<FsEntry> {
        self.metadata_cache
            .lock()
            .unwrap()
            .lookup_entry_by_inode(inode)
    }

    fn owner_of(&self, path: &str) -> Option<String> {
        self.metadata_cache
            .lock()
            .unwrap()
            .lookup_entry_by_path(path)
            .map(|e| e.node_id)
            .filter(|id| !id.is_empty())
    }

    fn catalog_path_in(
        &self,
        ctx: &OperationContext,
        path: &str,
    ) -> Result<Option<FsEntry>, StoreError> {
        let mut cache = self.metadata_cache.lock().unwrap();
        Self::check_persistence(&cache)?;
        let entry = cache
            .try_lookup_by_path(Some(ctx), path)
            .map_err(StoreError::Io)?;
        Ok(entry)
    }

    fn catalog_inode_in(
        &self,
        ctx: &OperationContext,
        inode: u64,
    ) -> Result<Option<FsEntry>, StoreError> {
        let mut cache = self.metadata_cache.lock().unwrap();
        Self::check_persistence(&cache)?;
        let entry = cache
            .try_lookup_by_inode(Some(ctx), inode)
            .map_err(StoreError::Io)?;
        Ok(entry)
    }

    fn list_in(&self, ctx: &OperationContext, path: &str) -> Result<Vec<StoreChild>, StoreError> {
        {
            let mut cache = self.metadata_cache.lock().unwrap();
            Self::check_persistence(&cache)?;
            if let Some(entries) = cache.fresh_children(ctx, path) {
                return Ok(entries.into_iter().map(store_child).collect());
            }
        }
        let refresh = self.ensure_listed_in(ctx, path);
        if let Err(error) = &refresh {
            if let Some(logger) = crate::telemetry::global()
                .filter(|logger| logger.enabled(crate::telemetry::Severity::Warning))
            {
                let mut event = crate::telemetry::Event::new(
                    crate::telemetry::Severity::Warning,
                    "store.listing",
                    "directory refresh failed; using cached catalog",
                );
                event.operation = Some("fallback".into());
                event.fields.insert("path".into(), serde_json::json!(path));
                event
                    .fields
                    .insert("error".into(), serde_json::json!(format!("{error:?}")));
                logger.emit_in(ctx, event);
            }
        }
        let mut cache = self.metadata_cache.lock().unwrap();
        Self::check_persistence(&cache)?;
        if let Some(entries) = cache.fresh_children(ctx, path) {
            return Ok(entries.into_iter().map(store_child).collect());
        }
        let entries = cache
            .try_lookup_children(Some(ctx), path)
            .map_err(StoreError::Io)?;
        if let Some(logger) = crate::telemetry::global()
            .filter(|logger| logger.enabled(crate::telemetry::Severity::Debug))
        {
            let mut event = crate::telemetry::Event::new(
                crate::telemetry::Severity::Debug,
                "store.listing",
                "directory served from catalog without fresh snapshot",
            );
            event.operation = Some("fallback".into());
            event.fields.insert("path".into(), serde_json::json!(path));
            event
                .fields
                .insert("refresh_failed".into(), serde_json::json!(refresh.is_err()));
            event
                .fields
                .insert("entries".into(), serde_json::json!(entries.len()));
            logger.emit_in(ctx, event);
        }
        Ok(entries.into_iter().map(store_child).collect())
    }

    fn ensure_listed_in(&self, ctx: &OperationContext, dir: &str) -> Result<(), StoreError> {
        {
            let mut cache = self.metadata_cache.lock().unwrap();
            Self::check_persistence(&cache)?;
            if cache.directory_is_fresh(ctx, dir) {
                return Ok(());
            }
        }
        self.refresh_listing_direct(ctx, dir, true)
    }

    fn ensure_listed_direct_in(&self, ctx: &OperationContext, dir: &str) -> Result<(), StoreError> {
        self.refresh_listing_direct(ctx, dir, false)
    }

    fn list_direct_in(
        &self,
        ctx: &OperationContext,
        path: &str,
    ) -> Result<Vec<StoreChild>, StoreError> {
        self.ensure_listed_direct_in(ctx, path)?;
        let mut cache = self.metadata_cache.lock().unwrap();
        Self::check_persistence(&cache)?;
        cache
            .try_lookup_children(Some(ctx), path)
            .map(|entries| entries.into_iter().map(store_child).collect())
            .map_err(StoreError::Io)
    }

    fn fresh_attr_in(
        &self,
        ctx: &OperationContext,
        path: &str,
    ) -> Result<Option<FileAttrData>, StoreError> {
        let mut cache = self.metadata_cache.lock().unwrap();
        Self::check_persistence(&cache)?;
        Ok(cache.fresh_attribute(ctx, path))
    }

    fn mutation_inode_in(&self, ctx: &OperationContext, inode: u64) {
        let mut generations = self.peer_generation.lock().unwrap();
        let mut cache = self.metadata_cache.lock().unwrap();
        match cache.try_lookup_by_inode(Some(ctx), inode) {
            Ok(Some(entry)) => {
                let generation = generations.entry(entry.node_id).or_default();
                *generation = generation.wrapping_add(1);
                cache.invalidate_fresh_directory(&parent_of(&entry.path));
            }
            _ => {
                for generation in generations.values_mut() {
                    *generation = generation.wrapping_add(1);
                }
                cache.invalidate_all_fresh();
            }
        }
    }

    /// Children as (inode, name, kind). A server error is reported to the
    /// caller, which decides whether browsing may fall back to the cache.
    fn get_children_in(&self, ctx: &OperationContext, path: &str) -> Vec<StoreChild> {
        self.list_in(ctx, path).unwrap_or_default()
    }

    fn create_in(
        &self,
        ctx: &OperationContext,
        path: &str,
        entry: CreateEntry,
    ) -> Result<u64, StoreError> {
        let Some(local) = self.local.as_deref() else {
            return Err(match entry {
                CreateEntry::File { .. } | CreateEntry::Directory { .. } => {
                    StoreError::Local(libc::ENOSYS)
                }
                _ => StoreError::NotPermitted,
            });
        };
        self.ensure_listed_direct_in(ctx, &parent_of(path))?;
        let _claim = self
            .control
            .get()
            .map(|mesh| self.rt.block_on(mesh.claim(ctx, path)))
            .transpose()?;
        match entry {
            CreateEntry::File { mode } => local
                .create(self, ctx, path, mode, Some(libc::O_WRONLY))
                .map(|(inode, _)| inode),
            CreateEntry::Directory { mode } => local
                .create(self, ctx, path, mode, None)
                .map(|(inode, _)| inode),
            CreateEntry::Special { mode, rdev } => {
                local.create_special(self, ctx, path, mode, rdev)
            }
            CreateEntry::Symlink { target } => local.create_symlink(self, ctx, path, &target),
        }
    }

    fn readlink_in(&self, ctx: &OperationContext, path: &str) -> Result<Vec<u8>, StoreError> {
        if let Some(local) = self.local_for(ctx, path)? {
            return local.readlink(path, ctx);
        }
        self.require_reachable(ctx, path)?;
        let (node_id, mut client) = self.client_for(ctx, path)?;
        let response = self
            .rt
            .block_on(rpc(
                client.read_link(ctx.request(ReadLinkRequest {
                    path: path.to_owned(),
                })),
                Completion::start(),
                RpcEvent::new(ctx, "read_link", self.node_id(), &node_id, Some(path)),
                |_| None,
            ))
            .map_err(|status| {
                if status.code() == tonic::Code::InvalidArgument
                    && status.message() == "not a symlink"
                {
                    StoreError::Local(libc::EINVAL)
                } else {
                    StoreError::from(status)
                }
            })?;
        self.conn_for(&node_id)?.touch();
        Ok(response.into_inner().target)
    }

    fn create_file_in(
        &self,
        ctx: &OperationContext,
        path: &str,
        mode: u32,
        flags: i32,
    ) -> Result<(u64, FileDescription), StoreError> {
        let local = self.local.as_ref().ok_or(StoreError::Local(libc::ENOSYS))?;
        self.ensure_listed_direct_in(ctx, &parent_of(path))?;
        let _claim = self
            .control
            .get()
            .map(|mesh| self.rt.block_on(mesh.claim(ctx, path)))
            .transpose()?;
        let (inode, file) = local.create(self, ctx, path, mode, Some(flags))?;
        Ok((
            inode,
            FileDescription::local(
                local.clone(),
                file.expect("regular file created with flags"),
                self.changes.clone(),
            ),
        ))
    }

    fn open_file_in(
        &self,
        ctx: &OperationContext,
        inode: u64,
        flags: i32,
    ) -> Result<FileDescription, StoreError> {
        let entry = self
            .catalog_inode_in(ctx, inode)?
            .ok_or(StoreError::NotFound)?;
        ctx.observe_path(&entry.path);
        if self.has_conflict(&entry.path) {
            return Err(StoreError::Local(libc::EIO));
        }
        ctx.observe_object(&entry.path, &entry.guid, &entry.node_id);
        if let Some(local) = &self.local
            && entry.node_id == self.node_id()
        {
            let file = local.open_file(self, ctx, &entry.path, &entry.guid, flags)?;
            return Ok(FileDescription::local(
                local.clone(),
                file,
                self.changes.clone(),
            ));
        }
        // The lookup already pinned (owner, GUID) for this inode. Do not look
        // up the pathname again to choose a peer: it might now name another file.
        let conn = self.conn_for(&entry.node_id)?;
        let path = entry.path;
        let guid = entry.guid;
        let connection = match self.control.get() {
            Some(mesh) => {
                let peer = mesh
                    .transport
                    .peer(&conn.node_id)
                    .ok_or_else(|| StoreError::Inaccessible(conn.node_id.clone()))?;
                self.rt.block_on(peer.work())
            }
            None => self.rt.block_on(
                self.work_hub()
                    .peer(
                        conn.standalone_owner.get().unwrap_or(&conn.node_id),
                        &conn.url,
                    )
                    .work(),
            ),
        }
        .map_err(crate::grpc::work::transport_status)?;
        let response = self.rt.block_on(rpc(
            crate::grpc::work::call(
                &connection,
                ctx,
                crate::punk_fs::WorkOp::Open,
                &guid,
                punk_fs::OpenFileRequest {
                    path: path.clone(),  // locator hint only
                    guid: String::new(), // work envelope owns the identity
                    flags,
                },
            ),
            Completion::start(),
            RpcEvent::new(ctx, "open_file", self.node_id(), &conn.node_id, Some(&path))
                .with_guid(&guid),
            |_: &punk_fs::OpenFileResponse| None,
        ))?;
        if response.get_ref().guid != guid {
            return Err(StoreError::Local(libc::ESTALE));
        }
        conn.touch();
        let handle = response.into_inner().handle;
        let work_open = self.work_application.hold(&connection, &guid, &handle)?;
        FileDescription::remote(
            work_open,
            connection,
            conn,
            self.rt.clone(),
            handle,
            self.node.node_id.clone(),
            path,
            guid,
        )
    }

    fn read_in(
        &self,
        ctx: &OperationContext,
        path: &str,
        offset: u64,
        size: u32,
    ) -> Result<Vec<u8>, StoreError> {
        if let Some(local) = self.local_for(ctx, path)? {
            return local.read(ctx, path, offset, size);
        }
        self.require_reachable(ctx, path)?;
        let (node_id, mut client) = self.client_for(ctx, path)?;
        let data = self
            .rt
            .block_on(rpc(
                client.read_file(ctx.request(ReadFileRequest {
                    path: path.to_owned(),
                    offset,
                    length: size,
                    ..Default::default()
                })),
                Completion::start(),
                RpcEvent::new(ctx, "read_file", self.node_id(), &node_id, Some(path)),
                |value| Some(value.data.len() as u64),
            ))?
            .into_inner()
            .data;
        self.conn_for(&node_id)?.touch();
        Ok(data)
    }

    fn write_in(
        &self,
        ctx: &OperationContext,
        path: &str,
        offset: u64,
        data: &[u8],
    ) -> Result<u32, StoreError> {
        self.ensure_listed_direct_in(ctx, &parent_of(path))?;
        if let Some(local) = self.local_for(ctx, path)? {
            let written = local.write(ctx, path, offset, data)?;
            if written > 0
                && let Some(inode) = self.get_inode(path)
            {
                self.mutation_inode_in(ctx, inode);
            }
            return Ok(written);
        }
        self.require_reachable(ctx, path)?;
        let (node_id, mut client) = self.client_for(ctx, path)?;
        let written = self
            .rt
            .block_on(rpc(
                client.write_file(ctx.request(WriteFileRequest {
                    path: path.to_owned(),
                    offset,
                    data: data.to_vec(),
                    ..Default::default()
                })),
                Completion::start(),
                RpcEvent::new(ctx, "write_file", self.node_id(), &node_id, Some(path)),
                |value| Some(value.written as u64),
            ))?
            .into_inner()
            .written;
        self.conn_for(&node_id)?.touch();
        if written > 0
            && let Some(inode) = self.get_inode(path)
        {
            self.mutation_inode_in(ctx, inode);
        }
        Ok(written)
    }

    fn fsync_in(
        &self,
        ctx: &OperationContext,
        path: &str,
        datasync: bool,
    ) -> Result<(), StoreError> {
        if let Some(local) = self.local_for(ctx, path)? {
            return local.fsync(ctx, path, datasync);
        }
        self.require_reachable(ctx, path)?;
        let (node_id, mut client) = self.client_for(ctx, path)?;
        self.rt.block_on(rpc(
            client.fsync_file(ctx.request(FsyncFileRequest {
                path: path.to_owned(),
                datasync,
                ..Default::default()
            })),
            Completion::start(),
            RpcEvent::new(ctx, "fsync_file", self.node_id(), &node_id, Some(path)),
            |_| None,
        ))?;
        self.conn_for(&node_id)?.touch();
        Ok(())
    }

    fn get_xattr_in(
        &self,
        ctx: &OperationContext,
        path: &str,
        name: &[u8],
    ) -> Result<Vec<u8>, StoreError> {
        if let Some(local) = self.local_for(ctx, path)? {
            return local.get_xattr(ctx, path, name);
        }
        self.require_reachable(ctx, path)?;
        let (node, mut client) = self.client_for(ctx, path)?;
        let request = punk_fs::XattrRequest {
            path: path.into(),
            name: name.into(),
            value: vec![],
            flags: 0,
        };
        let response = self.rt.block_on(rpc(
            client.get_xattr(ctx.request(request)),
            Completion::start(),
            RpcEvent::new(ctx, "get_xattr", self.node_id(), &node, Some(path)),
            |_| None,
        ))?;
        self.conn_for(&node)?.touch();
        Ok(response.into_inner().value)
    }
    fn list_xattr_in(&self, ctx: &OperationContext, path: &str) -> Result<Vec<u8>, StoreError> {
        if let Some(local) = self.local_for(ctx, path)? {
            return local.list_xattr(ctx, path);
        }
        self.require_reachable(ctx, path)?;
        let (node, mut client) = self.client_for(ctx, path)?;
        let request = punk_fs::XattrRequest {
            path: path.into(),
            name: vec![],
            value: vec![],
            flags: 0,
        };
        let response = self.rt.block_on(rpc(
            client.list_xattr(ctx.request(request)),
            Completion::start(),
            RpcEvent::new(ctx, "list_xattr", self.node_id(), &node, Some(path)),
            |response| Some(response.value.len() as u64),
        ))?;
        self.conn_for(&node)?.touch();
        Ok(response.into_inner().value)
    }
    fn set_xattr_in(
        &self,
        ctx: &OperationContext,
        path: &str,
        name: &[u8],
        value: &[u8],
        flags: i32,
    ) -> Result<(), StoreError> {
        self.ensure_listed_direct_in(ctx, &parent_of(path))?;
        if let Some(local) = self.local_for(ctx, path)? {
            local.set_xattr(ctx, path, name, value, flags)?;
            if let Some(inode) = self.get_inode(path) {
                self.mutation_inode_in(ctx, inode);
            }
            return Ok(());
        }
        self.require_reachable(ctx, path)?;
        let (node, mut client) = self.client_for(ctx, path)?;
        let request = punk_fs::XattrRequest {
            path: path.into(),
            name: name.into(),
            value: value.into(),
            flags,
        };
        self.rt.block_on(rpc(
            client.set_xattr(ctx.request(request)),
            Completion::start(),
            RpcEvent::new(ctx, "set_xattr", self.node_id(), &node, Some(path)),
            |_| None,
        ))?;
        self.conn_for(&node)?.touch();
        if let Some(inode) = self.get_inode(path) {
            self.mutation_inode_in(ctx, inode);
        }
        Ok(())
    }
    fn remove_xattr_in(
        &self,
        ctx: &OperationContext,
        path: &str,
        name: &[u8],
    ) -> Result<(), StoreError> {
        self.ensure_listed_direct_in(ctx, &parent_of(path))?;
        if let Some(local) = self.local_for(ctx, path)? {
            local.remove_xattr(ctx, path, name)?;
            if let Some(inode) = self.get_inode(path) {
                self.mutation_inode_in(ctx, inode);
            }
            return Ok(());
        }
        self.require_reachable(ctx, path)?;
        let (node, mut client) = self.client_for(ctx, path)?;
        let request = punk_fs::XattrRequest {
            path: path.into(),
            name: name.into(),
            value: vec![],
            flags: 0,
        };
        self.rt.block_on(rpc(
            client.remove_xattr(ctx.request(request)),
            Completion::start(),
            RpcEvent::new(ctx, "remove_xattr", self.node_id(), &node, Some(path)),
            |_| None,
        ))?;
        self.conn_for(&node)?.touch();
        if let Some(inode) = self.get_inode(path) {
            self.mutation_inode_in(ctx, inode);
        }
        Ok(())
    }

    fn setattr_in(
        &self,
        ctx: &OperationContext,
        path: &str,
        changes: SetattrChanges,
    ) -> Result<FileAttrData, StoreError> {
        self.ensure_listed_direct_in(ctx, &parent_of(path))?;
        if let Some(local) = self.local_for(ctx, path)? {
            let attr = local.setattr(self, ctx, path, changes)?;
            if let Some(inode) = self.get_inode(path) {
                self.mutation_inode_in(ctx, inode);
            }
            return Ok(attr);
        }
        self.require_reachable(ctx, path)?;
        let expected = self.catalog_path_in(ctx, path)?;
        let (node_id, mut client) = self.client_for(ctx, path)?;
        let generation = self.owner_generation(&node_id);
        let started = Instant::now();
        let resp = self.rt.block_on(rpc(
            client.set_attr(ctx.request(SetAttrRequest {
                path: path.to_owned(),
                mode: changes.mode,
                size: changes.size,
                accessed_unix: changes.accessed_unix,
                modified_unix: changes.modified_unix,
                uid: changes.uid,
                gid: changes.gid,
                accessed_nanos: changes.accessed_nanos,
                modified_nanos: changes.modified_nanos,
                ..Default::default()
            })),
            Completion::start(),
            RpcEvent::new(ctx, "set_attr", self.node_id(), &node_id, Some(path)),
            |_| None,
        ))?;
        self.conn_for(&node_id)?.touch();

        let attr = attr_from_proto(resp.into_inner().attr.unwrap_or_default());
        let changed_generation = self.fence_owner_change(path, &node_id);
        if changed_generation == generation.wrapping_add(1) {
            self.store_attr_checked(
                ctx,
                path,
                expected.as_ref(),
                &node_id,
                changed_generation,
                &attr,
                started,
            )?;
        }
        Ok(attr)
    }

    fn refresh_in(&self, ctx: &OperationContext, path: &str) -> Result<FileAttrData, StoreError> {
        if let Some(local) = self.local_for(ctx, path)? {
            return local.refresh(self, ctx, path);
        }
        let expected = self.catalog_path_in(ctx, path)?;
        let owner = self.node_of(ctx, path)?;
        let generation = self.owner_generation(&owner);
        let started = Instant::now();
        let (node, attr) = self.getattr(ctx, path)?;
        if node != owner {
            return Err(StoreError::Io(
                "owner changed during attribute refresh".into(),
            ));
        }
        if !self.store_attr_checked(
            ctx,
            path,
            expected.as_ref(),
            &owner,
            generation,
            &attr,
            started,
        )? {
            return Err(StoreError::Io("attribute refresh superseded".into()));
        }
        Ok(attr)
    }

    fn statfs_in(&self, ctx: &OperationContext) -> Result<StatFs, StoreError> {
        if let Some(local) = self.local.as_deref() {
            return local.statfs(ctx);
        }
        // Capacity is reported by the first reachable node: an aggregate
        // would claim space no single node can actually serve.
        let mut resp = None;
        let nodes = self.nodes.read().unwrap().clone();
        for conn in nodes {
            let mut client = conn.client.clone();
            let answer = self.rt.block_on(rpc(
                client.stat_fs(ctx.request(StatFsRequest {})),
                Completion::start(),
                RpcEvent::new(ctx, "stat_fs", self.node_id(), &conn.node_id, None),
                |_| None,
            ));
            if let Ok(answer) = answer {
                conn.touch();
                resp = Some(answer.into_inner());
                break;
            }
        }
        let resp = resp.ok_or_else(|| StoreError::Io("no backing node answered".into()))?;
        Ok(StatFs {
            blocks: resp.blocks,
            bfree: resp.bfree,
            bavail: resp.bavail,
            files: resp.files,
            ffree: resp.ffree,
            block_size: resp.block_size,
            name_length: resp.name_length,
            fragment_size: resp.fragment_size,
        })
    }

    fn unlink_in(&self, ctx: &OperationContext, path: &str) -> Result<(), StoreError> {
        self.ensure_listed_direct_in(ctx, &parent_of(path))?;
        if let Some(local) = self.local_for(ctx, path)? {
            return local.unlink(self, ctx, path);
        }
        // Combined mounts do not support remote regular-file replacement yet.
        if let Some(local) = &self.local
            && !self
                .get_inode(path)
                .and_then(|ino| self.get_entry(ino))
                .is_some_and(|entry| entry.kind == FsEntryKind::Link)
        {
            let error = Err(StoreError::NotPermitted);
            local.log(ctx, "unlink", &error);
            return error;
        }
        self.require_reachable(ctx, path)?;
        let (node_id, mut client) = self.client_for(ctx, path)?;
        self.rt.block_on(rpc(
            client.remove_file(ctx.request(punk_fs::RemoveFileRequest {
                path: path.to_owned(),
            })),
            Completion::start(),
            RpcEvent::new(ctx, "remove_file", self.node_id(), &node_id, Some(path)),
            |_| None,
        ))?;
        self.conn_for(&node_id)?.touch();
        self.after_mutation(ctx, path, &node_id)?;
        Ok(())
    }

    fn rmdir_in(&self, ctx: &OperationContext, path: &str) -> Result<(), StoreError> {
        self.ensure_listed_direct_in(ctx, &parent_of(path))?;
        if self
            .catalog_path_in(ctx, path)?
            .is_some_and(|entry| entry.kind == FsEntryKind::Directory)
            && !self.list_direct_in(ctx, path)?.is_empty()
        {
            return Err(StoreError::Local(libc::ENOTEMPTY));
        }
        if let Some(local) = self.local_for(ctx, path)? {
            return local.rmdir(self, ctx, path);
        }
        self.require_reachable(ctx, path)?;
        let (node_id, mut client) = self.client_for(ctx, path)?;
        self.rt.block_on(rpc(
            client.remove_dir(ctx.request(punk_fs::RemoveDirRequest {
                path: path.to_owned(),
            })),
            Completion::start(),
            RpcEvent::new(ctx, "remove_dir", self.node_id(), &node_id, Some(path)),
            |_| None,
        ))?;
        self.conn_for(&node_id)?.touch();
        self.after_mutation(ctx, path, &node_id)?;
        Ok(())
    }

    fn rename_in(
        &self,
        ctx: &OperationContext,
        old: &str,
        new: &str,
        flags: RenameFlags,
    ) -> Result<(), StoreError> {
        self.ensure_listed_direct_in(ctx, &parent_of(old))?;
        if parent_of(old) != parent_of(new) {
            self.ensure_listed_direct_in(ctx, &parent_of(new))?;
        }
        self.check_conflict(new)?;
        let local_source = self.local_for(ctx, old)?;
        if let Some(local) = local_source {
            self.validate_owner_rename_in(ctx, old, new, &self.node.node_id)?;
            return local.rename(self, ctx, old, new, flags);
        }
        if flags.contains(RenameFlags::RENAME_EXCHANGE) {
            let mut cache = self.metadata_cache.lock().unwrap();
            let source = cache
                .lookup_entry_by_path(old)
                .ok_or(StoreError::NotFound)?;
            let destination = cache
                .lookup_entry_by_path(new)
                .ok_or(StoreError::NotFound)?;
            if source.node_id != destination.node_id {
                return Err(StoreError::Local(libc::EXDEV));
            }
            drop(cache);
            if self.has_conflict(old) || self.has_conflict(new) {
                return Err(StoreError::Local(libc::EIO));
            }
        }
        self.require_reachable(ctx, old)?;
        let (node_id, mut client) = self.client_for(ctx, old)?;
        self.validate_owner_rename_in(ctx, old, new, &node_id)?;
        self.rt.block_on(rpc(
            client.rename(ctx.request(punk_fs::RenameRequest {
                old_path: old.to_owned(),
                new_path: new.to_owned(),
                flags: flags.bits(),
            })),
            Completion::start(),
            RpcEvent::new(ctx, "rename", self.node_id(), &node_id, Some(old)),
            |_| None,
        ))?;
        self.conn_for(&node_id)?.touch();

        self.after_rename(ctx, old, new, &node_id, flags)
    }
}

impl Store {
    fn after_rename(
        &self,
        ctx: &OperationContext,
        old: &str,
        new: &str,
        owner: &str,
        flags: RenameFlags,
    ) -> Result<(), StoreError> {
        // Fence stale listings of either the local backing or a peer. A
        // concurrent publication must not move another owner's entries.
        {
            let mut generations = self.peer_generation.lock().unwrap();
            let generation = generations.entry(owner.to_owned()).or_default();
            *generation = generation.wrapping_add(1);
            let mut cache = self.metadata_cache.lock().unwrap();
            Self::check_persistence(&cache)?;
            Self::check_rename_owner(&mut cache, ctx, old, new, owner)?;
            if flags.contains(RenameFlags::RENAME_EXCHANGE) {
                cache.exchange_entries_in(ctx, old, new);
            } else {
                cache.rename_entry_in(ctx, old, new);
            }
            Self::check_admission(&cache)?;
        }
        self.invalidate(&parent_of(old));
        self.invalidate(&parent_of(new));
        Ok(())
    }
    /// Refuse an operation that needs bytes from a node we cannot reach.
    ///
    /// This is what makes "node down" cheap instead of pathological: we
    /// answer from `last_seen` rather than paying a connect timeout on
    /// every `cat`. Browsing (`ls`, `stat`) deliberately does not call this
    /// — the namespace stays visible while the content is not.
    fn require_reachable(&self, ctx: &OperationContext, path: &str) -> Result<(), StoreError> {
        let node_id = self.node_of(ctx, path)?;
        let conn = self.conn_for(&node_id)?;
        if self.control.get().is_some() {
            return if self.can_contact(&conn) {
                Ok(())
            } else {
                Err(StoreError::Inaccessible(node_id))
            };
        }
        if conn.reachable(Self::reachability_window()) {
            return Ok(());
        }
        // Never seen, or silent for too long: one cheap retry, because a
        // node that just came back should not need a second syscall.
        let mut client = conn.client.clone();
        let alive = self
            .rt
            .block_on(rpc(
                client.get_attr(ctx.request(GetAttrRequest {
                    path: path.to_owned(),
                    ..Default::default()
                })),
                Completion::start(),
                RpcEvent::new(ctx, "get_attr", self.node_id(), &node_id, Some(path)),
                |_| None,
            ))
            .is_ok();
        if alive {
            conn.touch();
            Ok(())
        } else {
            Err(StoreError::Inaccessible(node_id))
        }
    }

    /// Update the local snapshot after a successful mutation of `path`.
    ///
    /// The entry is dropped (or, for a directory, its children are) and the
    /// containing directory is invalidated so the next listing refetches.
    fn after_mutation(
        &self,
        ctx: &OperationContext,
        path: &str,
        owner: &str,
    ) -> Result<(), StoreError> {
        let parent = parent_of(path);
        self.invalidate(&parent);
        let mut generations = self.peer_generation.lock().unwrap();
        let generation = generations.entry(owner.to_owned()).or_default();
        *generation = generation.wrapping_add(1);
        let mut cache = self.metadata_cache.lock().unwrap();
        Self::check_persistence(&cache)?;
        cache.remove_owner_entry_in(ctx, path, owner);
        Self::check_admission(&cache)
    }
}
