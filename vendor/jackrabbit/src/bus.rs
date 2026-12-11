use super::{Lane, Message, Outcome, Peer, Receipt, Reply, Route};
use std::{collections::BTreeMap, sync::Arc};

/// A local routing table. No network I/O happens in `publish`.
pub struct Bus<L = Lane> {
    peers: BTreeMap<String, (Peer, L)>,
}
impl<L> Default for Bus<L> {
    fn default() -> Self {
        Self {
            peers: BTreeMap::new(),
        }
    }
}
impl<L: Route> Bus<L> {
    /// Replaces the old session without changing the peer's identity.
    pub fn enroll(&mut self, peer: Peer, lane: L) {
        self.peers.insert(peer.id.clone(), (peer, lane));
    }
    /// Remove before draining so a departing peer cannot receive new offers.
    pub fn leave(&mut self, id: &str) -> Option<L> {
        self.peers.remove(id).map(|(_, lane)| lane)
    }
    /// Match a `peer_id` label exactly, or fan out by type if that label is absent.
    pub fn publish(&self, message: Message) -> Publication {
        let message = Arc::new(message);
        let attempts = if let Some(id) = message.label("peer_id") {
            let receipt = match self.peers.get(id) {
                Some((_, lane)) => lane.offer(message.clone()),
                None => {
                    let (tx, receipt) = Receipt::channel();
                    let _ = tx.send(Outcome::Offline);
                    receipt
                }
            };
            BTreeMap::from([(id.to_owned(), receipt)])
        } else {
            self.peers
                .values()
                .filter(|(p, _)| p.accepts(&message.kind))
                .map(|(p, l)| (p.id.clone(), l.offer(message.clone())))
                .collect()
        };
        Publication {
            message,
            attempts,
            replies: BTreeMap::new(),
        }
    }
    /// Retry only the original recipient. Addressed messages may be replayed after a
    /// missing receipt; receivers own idempotency. Never replay an admitted handoff.
    pub fn retry(&self, publication: &mut Publication, id: &str) -> bool {
        let Some(receipt) = publication.attempts.get_mut(id) else {
            return false;
        };
        let Some((peer, lane)) = self.peers.get(id) else {
            return false;
        };
        let direct = publication.message.label("peer_id") == Some(id);
        let retryable = match receipt.settled() {
            Some(Outcome::Unknown) => direct,
            Some(Outcome::Offline | Outcome::Full | Outcome::Rejected) => true,
            _ => false,
        };
        if !retryable || (!direct && !peer.accepts(&publication.message.kind)) {
            return false;
        }
        *receipt = lane.offer(publication.message.clone());
        true
    }
}

/// Owned by the publisher; drop when no more replies or retries are wanted.
pub struct Publication {
    message: Arc<Message>,
    attempts: BTreeMap<String, Receipt>,
    replies: BTreeMap<String, Vec<u8>>,
}
impl Publication {
    pub fn id(&self) -> &str {
        &self.message.id
    }
    pub fn recipients(&self) -> impl Iterator<Item = &str> {
        self.attempts.keys().map(String::as_str)
    }
    pub async fn outcome(&mut self, peer: &str) -> Option<Outcome> {
        Some(self.attempts.get_mut(peer)?.outcome().await)
    }
    /// Feed asynchronous replies here as they arrive. Keep at most one per eligible peer.
    pub fn append(&mut self, reply: Reply) -> bool {
        if reply.message_id != self.id()
            || !self.attempts.contains_key(&reply.peer)
            || self.replies.contains_key(&reply.peer)
        {
            return false;
        }
        self.replies.insert(reply.peer, reply.payload);
        true
    }
    /// Application replies still missing from the original snapshot, not transport ACKs.
    pub fn missing_replies(&self) -> impl Iterator<Item = &str> {
        self.recipients()
            .filter(|id| !self.replies.contains_key(*id))
    }
    pub fn replies(&self) -> &BTreeMap<String, Vec<u8>> {
        &self.replies
    }
}
