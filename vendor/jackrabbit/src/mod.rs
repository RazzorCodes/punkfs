//! Per-peer, type-based fanout. No central registry or affinity dependencies.
mod bus;
mod clock;
mod connector;
mod lane;
mod message;
mod peer;
#[cfg(feature = "jackrabbit-tcp")]
pub mod tcp;

pub use bus::{Bus, Publication};
pub use clock::{PeerClock, Timestamp};
pub use connector::{Connector, Outcome};
pub use lane::{Lane, Receipt, Route};
pub use message::{Message, Reply};
pub use peer::Peer;
