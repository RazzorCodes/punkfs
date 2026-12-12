//! Per-peer, type-based fanout. No central registry or affinity dependencies.
mod bus;
mod clock;
mod connector;
#[cfg(feature = "jackrabbit-mesh")]
pub mod discovery;
mod lane;
#[cfg(feature = "jackrabbit-mesh")]
pub mod mesh;
mod message;
mod peer;
#[cfg(feature = "jackrabbit-tcp")]
pub mod tcp;

pub use bus::{Bus, Publication};
pub use clock::{PeerClock, Timestamp};
pub use connector::{Connector, Outcome};
#[cfg(feature = "jackrabbit-mesh")]
pub use discovery::{AvahiSettings, DiscoveryEvent};
#[cfg(feature = "jackrabbit-work")]
pub use jr_work as work;
pub use lane::{Lane, Receipt, Route};
#[cfg(all(feature = "jackrabbit-mesh", feature = "jackrabbit-work"))]
pub use mesh::RemotePeer;
#[cfg(feature = "jackrabbit-mesh")]
pub use mesh::{Endpoint, Mesh as PeerMesh, MeshHandler, MeshSettings, StaticPeer};
pub use message::{Message, Reply};
pub use peer::Peer;
