//! punkfs: the amalgamation — fs (fuse), grpc, store.
pub mod config;
pub mod core;
pub mod db;
mod filesystem;
mod fleet;
pub use core::store;
#[path = "api/grpc/mod.rs"]
pub mod grpc;
pub mod telemetry;

pub use core::cache::metadata::FsNode;
pub use filesystem::filesystem::{Fs as PunkFs, MountOptions};
pub use store::{SetattrChanges, StatFs, Store, StoreApi, StoreChild, StoreError};

pub const TIMEOUT: std::time::Duration = std::time::Duration::from_secs(0);

use std::collections::HashSet;
use std::error::Error;
use std::net::{SocketAddr, TcpListener};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::oneshot;
use tonic::transport::Server;

use crate::core::backing::Backing;
use crate::fleet::peer;
use crate::grpc::service::PunkFsService;
use crate::telemetry::{Event, Severity};

/// Configuration for one mounted and served backing directory.
pub struct NodeConfig {
    pub mountpoint: PathBuf,
    pub node_id: String,
    pub listen: SocketAddr,
    pub peers: Vec<(String, String)>,
    pub discovery_interface: Option<String>,
    pub discovery_timeout: Duration,
    pub route_console: bool,
    pub allow_other: bool,
    pub db_path: Option<PathBuf>,
    pub cache_ttl: Option<Duration>,
    pub cache_max_entries: Option<usize>,
}

fn lifecycle(severity: Severity, message: &str, node: &str) {
    if let Some(logger) = telemetry::global() {
        let mut event = Event::new(severity, "node.lifecycle", message);
        event
            .fields
            .insert("node_id".into(), serde_json::json!(node));
        logger.emit(event);
    }
}

/// Run a serving node until a termination signal or unexpected component exit.
/// This is synchronous so FUSE and the synchronous store are created and
/// dropped outside an async runtime.
pub fn run(config: NodeConfig) -> Result<(), Box<dyn Error>> {
    let node = config.node_id.clone();
    let result = run_inner(config);
    if result.is_err() {
        lifecycle(Severity::Error, "node failed", &node);
    }
    result
}

fn run_inner(config: NodeConfig) -> Result<(), Box<dyn Error>> {
    if config.node_id.is_empty() {
        return Err("node id must not be empty".into());
    }
    // A loopback-only listener is not reachable from the LAN. An explicit
    // interface can still enable local discovery.
    let discover = !config.listen.ip().is_loopback() || config.discovery_interface.is_some();
    if config.node_id.len() > 256 || config.peers.iter().any(|(id, _)| id.len() > 256) {
        return Err("peer IDs must fit the Jackrabbit hello".into());
    }
    let limit = fleet::enrollment::MAX_NODE_ID_BYTES;
    if discover && config.node_id.len() > limit {
        return Err(format!("node ID must be at most {limit} bytes for Avahi discovery").into());
    }
    let mut ids = HashSet::new();
    for (id, url) in &config.peers {
        if id.is_empty() || url.is_empty() || id == &config.node_id || !ids.insert(id) {
            return Err("peer IDs must be nonempty, unique, and different from the local ID; URLs must not be empty".into());
        }
    }

    // Pin and bind before mounting: any failure leaves the directory uncovered.
    let backing = Arc::new(Backing::open(&config.mountpoint, &config.node_id)?);
    backing.reject_fuse_mount()?;
    let listener = TcpListener::bind(config.listen)?;
    listener.set_nonblocking(true)?;
    let actual_addr = listener.local_addr()?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(32)
        .enable_all()
        .build()?;
    let store = Arc::new(Store::new_with_backing(
        &[],
        backing.clone(),
        config.db_path.as_deref(),
        config.cache_ttl,
        config.cache_max_entries,
    )?);
    for (id, url) in &config.peers {
        store.set_peer(id, url).map_err(std::io::Error::other)?;
    }
    let known_peers = store.peer_ids()?;
    fleet::enrollment::searching(&known_peers);

    // Scan before exposing the FUSE mount so lookup cannot race the snapshot.
    let scan_ctx = telemetry::OperationContext::new();
    let scanned = peer::scan_local_startup(&backing, &store, &scan_ctx)?;
    if let Some(logger) = telemetry::global() {
        let mut event = Event::new(
            Severity::Info,
            "node.lifecycle",
            "startup local scan completed",
        );
        event
            .fields
            .insert("node_id".into(), serde_json::json!(&config.node_id));
        event
            .fields
            .insert("entries".into(), serde_json::json!(scanned));
        logger.emit_in(&scan_ctx, event);
    }

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let peers: fleet::enrollment::Peers = Arc::new(std::sync::RwLock::new(
        config.peers.iter().cloned().collect(),
    ));
    let found: fleet::enrollment::Found = Arc::new(std::sync::Mutex::new(HashSet::new()));
    let mut state = config
        .db_path
        .clone()
        .unwrap_or_else(|| config::NodeTomlConfig::default_db_path(&config.node_id))
        .into_os_string();
    state.push(".jr-clock");
    let mesh = fleet::jackrabbit::Mesh::new(
        actual_addr,
        std::path::Path::new(&state),
        peers.clone(),
        found.clone(),
        backing.clone(),
        &store,
    )?;
    store
        .control
        .set(mesh.clone())
        .map_err(|_| "control already initialized")?;
    let (publisher, changes) = peer::notifications(backing.clone());
    store.set_local_publisher(publisher);
    runtime.spawn(mesh.clone().updates(changes));
    runtime.spawn(mesh.clone().dial());
    let session = PunkFs::mount(
        &config.mountpoint,
        MountOptions {
            store: store.clone(),
            route_console: config.route_console,
            allow_other: config.allow_other,
        },
    )?;
    let service = PunkFsService::from_backing_with_catalog(backing, false, Some(store.clone()));
    let mut server = runtime.spawn(async move {
        let listener = tokio::net::TcpListener::from_std(listener)?;
        Server::builder()
            .concurrency_limit_per_connection(32)
            .add_service(service.grpc())
            .serve_with_incoming_shutdown(mesh.serve(listener), async {
                let _ = shutdown_rx.await;
            })
            .await
            .map_err(std::io::Error::other)
    });
    let discovery = discover.then(|| {
        fleet::enrollment::start(
            config.node_id.clone(),
            actual_addr,
            config.discovery_interface.clone(),
            config.discovery_timeout,
            store.clone(),
            peers,
            config.peers.iter().cloned().collect(),
            found,
            known_peers,
        )
    });
    lifecycle(Severity::Info, "node started", &config.node_id);
    println!(
        "mounted {} and serving {} as {}",
        config.mountpoint.display(),
        actual_addr,
        config.node_id
    );

    let mut server_observed = false;
    let reason: Result<(), Box<dyn Error>> = runtime.block_on(async {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        loop {
            tokio::select! {
                result = tokio::signal::ctrl_c() => { result?; break Ok(()); }
                _ = term.recv() => break Ok(()),
                result = &mut server => {
                    server_observed = true;
                    break Err(format!("backing server stopped unexpectedly: {result:?}").into());
                }
                _ = tokio::time::sleep(Duration::from_millis(100)) => {
                    if session.guard.is_finished() { break Err("FUSE session stopped unexpectedly".into()); }
                }
            }
        }
    });
    lifecycle(
        if reason.is_ok() {
            Severity::Info
        } else {
            Severity::Error
        },
        "node stopping",
        &config.node_id,
    );
    if let Some(discovery) = &discovery {
        discovery.stop();
    }
    let _ = shutdown_tx.send(());
    // Keep the runtime alive while FUSE and the server drain.
    let (unmount_tx, unmount_rx) = std::sync::mpsc::sync_channel(1);
    std::thread::spawn(move || {
        let _ = unmount_tx.send(session.umount_and_join());
    });
    let unmount = unmount_rx
        .recv_timeout(Duration::from_secs(5))
        .map_err(|_| std::io::Error::other("FUSE unmount did not finish within 5 seconds"))
        .and_then(|result| result);
    drop(discovery);
    let server_result =
        if server_observed {
            None
        } else {
            Some(runtime.block_on(async {
                tokio::time::timeout(Duration::from_secs(5), &mut server).await
            }))
        };
    if let Some(result) = server_result {
        match result {
            Ok(Ok(Ok(()))) => {}
            other => {
                server.abort();
                lifecycle(
                    Severity::Warning,
                    "server did not shut down cleanly",
                    &config.node_id,
                );
                runtime.shutdown_timeout(Duration::from_secs(1));
                return Err(format!("server shutdown: {other:?}").into());
            }
        }
    }
    runtime.shutdown_timeout(Duration::from_secs(1));
    unmount?;
    store
        .flush_catalog()
        .map_err(|error| std::io::Error::other(format!("catalog shutdown: {error:?}")))?;
    reason
}

#[path = "api/grpc/gen/punk_fs.rs"]
pub mod punk_fs;
