//! Local catalog startup and outgoing invalidation hints. No inventories cross this boundary.
use crate::{
    core::{
        backing::Backing,
        types::{Availability, FsEntry, FsEntryKind},
    },
    store::Store,
    telemetry::{self, Event, OperationContext, Severity},
};
use std::{collections::VecDeque, io, sync::Arc};
use tokio::sync::mpsc;

pub(crate) fn log(
    ctx: &OperationContext,
    severity: Severity,
    operation: &str,
    message: &str,
    node: &str,
    peer: Option<&str>,
) {
    if let Some(logger) = telemetry::global() {
        let mut event = Event::new(severity, "peer.control", message);
        event.operation = Some(operation.into());
        event
            .fields
            .insert("node_id".into(), serde_json::json!(node));
        if let Some(peer) = peer {
            event
                .fields
                .insert("peer_id".into(), serde_json::json!(peer));
        }
        logger.emit_in(ctx, event);
    }
}
/// Local startup scan populates the local catalog only.
pub(crate) fn scan_local_startup(
    backing: &Backing,
    store: &Store,
    ctx: &OperationContext,
) -> io::Result<usize> {
    let mut queue = VecDeque::from(["/".to_owned()]);
    let mut entries = Vec::new();
    while let Some(dir) = queue.pop_front() {
        let real = backing.existing(&dir)?;
        for child in std::fs::read_dir(&real)? {
            let child = child?;
            let name = child
                .file_name()
                .into_string()
                .map_err(|_| io::Error::other("non UTF-8 backing name"))?;
            let path = format!("{}/{name}", dir.trim_end_matches('/'));
            let attr = backing.attr_for(&path, &child.path())?;
            if attr.kind == FsEntryKind::Directory {
                queue.push_back(path.clone());
            }
            entries.push(FsEntry {
                inode: 0,
                path,
                guid: attr.guid.clone(),
                kind: attr.kind,
                node_id: backing.node_id().into(),
                attr,
                availability: Availability::Available,
            });
        }
    }
    store
        .reconcile_owner_snapshot_in(ctx, backing.node_id(), entries)
        .map_err(|e| io::Error::other(format!("local catalog: {e:?}")))
}
#[derive(Clone)]
pub(crate) struct Publisher {
    backing: Arc<Backing>,
    tx: mpsc::Sender<(OperationContext, String)>,
}
impl Publisher {
    pub(crate) fn created(&self, ctx: &OperationContext, path: &str) {
        if self.tx.try_send((ctx.clone(), path.to_owned())).is_err() {
            log(
                ctx,
                Severity::Warning,
                "update",
                "update queue unavailable",
                self.backing.node_id(),
                None,
            );
        }
    }
}
pub(crate) fn notifications(
    backing: Arc<Backing>,
) -> (Publisher, mpsc::Receiver<(OperationContext, String)>) {
    let (tx, rx) = mpsc::channel(64);
    (Publisher { backing, tx }, rx)
}
