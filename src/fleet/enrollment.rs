//! Local enrollment diagnostics. Discovery runs inside Jackrabbit.
use crate::telemetry::{self, Event, Severity};
use jackrabbit::DiscoveryEvent;
/// `node=<hex>` must fit into Avahi's 255-byte TXT string.
pub(crate) const MAX_NODE_ID_BYTES: usize = (255 - "node=".len()) / 2;

pub(crate) fn log(severity: Severity, message: &str, peer: Option<&str>, detail: Option<&str>) {
    if let Some(logger) = telemetry::global() {
        let mut event = Event::new(severity, "fleet.enrollment", message);
        if let Some(peer) = peer {
            event
                .fields
                .insert("peer_id".into(), serde_json::json!(peer));
        }
        if let Some(detail) = detail {
            event
                .fields
                .insert("detail".into(), serde_json::json!(detail));
        }
        logger.emit(event);
    }
}

pub(crate) fn searching(known: &[String]) {
    for id in known {
        log(Severity::Info, "searching for known peer", Some(id), None);
    }
}

pub(crate) fn report(event: DiscoveryEvent) {
    match event {
        DiscoveryEvent::Found { peer_id, .. } => log(
            Severity::Info,
            "peer advertisement found",
            Some(&peer_id),
            None,
        ),
        DiscoveryEvent::Withdrawn { peer_id, .. } => log(
            Severity::Info,
            "peer advertisement withdrawn",
            Some(&peer_id),
            None,
        ),
        DiscoveryEvent::Unavailable { detail } => log(
            Severity::Warning,
            "Avahi discovery unavailable; retrying",
            None,
            Some(&detail),
        ),
        DiscoveryEvent::KnownPeerNotFoundYet { peer_id } => log(
            Severity::Info,
            "known peer not found yet",
            Some(&peer_id),
            None,
        ),
    }
}
