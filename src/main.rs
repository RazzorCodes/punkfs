//! Mount a local directory and merge optional remote punkfs nodes into it.
use punkfs::{FsNode, PunkFs};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let _telemetry =
        punkfs::telemetry::init_global(punkfs::telemetry::Config::from_env("punkfs")?)?;
    let config = punkfs::config::parser::parse()?;
    if config.listen.is_some() || !config.peers.is_empty() || config.discovery_interface.is_some() {
        let listen = config
            .listen
            .unwrap_or_else(|| std::net::SocketAddr::from(([127, 0, 0, 1], 0)));
        return punkfs::run(punkfs::NodeConfig {
            mountpoint: config.mountpoint,
            node_id: config.node_id,
            listen,
            peers: config.peers,
            discovery_interface: config.discovery_interface,
            discovery_timeout: config.discovery_timeout,
            route_console: config.route_console,
            allow_other: config.allow_other,
            db_path: Some(config.db_path),
            cache_ttl: Some(config.cache_ttl),
            cache_max_entries: Some(config.cache_max_entries),
        });
    }
    let node = FsNode {
        node_id: config.node_id,
    };
    let store = std::sync::Arc::new(punkfs::Store::new_local_with_cache(
        &config.peers,
        node,
        &config.mountpoint,
        &config.db_path,
        config.cache_ttl,
        config.cache_max_entries,
    )?);
    let _session = PunkFs::mount(
        &config.mountpoint,
        punkfs::MountOptions {
            store,
            allow_other: config.allow_other,
            route_console: config.route_console,
        },
    )?;
    println!("mounted {}", config.mountpoint.display());
    loop {
        std::thread::park();
    }
}
