use super::{PeerClock, Timestamp};
use std::collections::BTreeMap;
use uuid::Uuid;

/// Immutable once published. ETags are opaque; ordering is by sender timestamp.
#[derive(Debug, PartialEq, Eq)]
#[cfg_attr(
    feature = "jackrabbit-tcp",
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct Message {
    pub id: String,
    pub kind: String,
    pub time_sent: Timestamp,
    /// Dynamic labels. Only `peer_id` has routing semantics; other keys are opaque.
    #[cfg_attr(
        feature = "jackrabbit-tcp",
        serde(default, skip_serializing_if = "BTreeMap::is_empty")
    )]
    pub labels: BTreeMap<String, String>,
    pub etag: String,
    pub payload: Vec<u8>,
}

impl Message {
    /// Convenience for ephemeral senders. Stable identities should use `PeerClock::message`.
    pub fn new(kind: &str, etag: &str, payload: Vec<u8>) -> Self {
        static CLOCK: PeerClock = PeerClock::volatile();
        CLOCK.message(kind, etag, payload)
    }

    pub fn with_label(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.labels.insert(key.into(), value.into());
        self
    }

    pub fn label(&self, key: &str) -> Option<&str> {
        self.labels.get(key).map(String::as_str)
    }
}

impl PeerClock {
    pub fn message(&self, kind: &str, etag: &str, payload: Vec<u8>) -> Message {
        Message {
            time_sent: self.now(),
            labels: BTreeMap::new(),
            id: Uuid::new_v4().to_string(),
            kind: kind.into(),
            etag: etag.into(),
            payload,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct Reply {
    pub peer: String,
    pub message_id: String,
    pub payload: Vec<u8>,
}
