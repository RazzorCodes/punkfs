//! PunkFS application protocol over Jackrabbit work. Jackrabbit owns transport,
//! connection lifetime, and framing; these messages contain no transport state.
//! Hints cover mutations through PunkFS only; raw backing-filesystem changes are
//! not watched and notifications are best-effort, never a replay mechanism.
use crate::punk_fs::{self as pb, punk_fs_server::PunkFs};
use crate::telemetry::{self, Event, OperationContext, Severity};
use jackrabbit::work::{Handler, WorkConnection, WorkHub};
use prost::Message;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock, Weak};
use tonic::{Request, Status};

use pb::{WorkOp, WorkRequest, WorkResponse};

#[derive(Clone, Debug)]
pub(crate) struct WorkGuid(pub String);

type ChangeSender = tokio::sync::broadcast::Sender<crate::store::RemoteChange>;

enum Destination {
    Remote(WorkConnection),
    Local {
        owner: String,
        changes: ChangeSender,
    },
}

type OpensByGuid = HashMap<String, HashMap<String, Destination>>;

#[derive(Clone, Default)]
pub(crate) struct Interests(
    Arc<Mutex<OpensByGuid>>,
    Arc<OnceLock<crate::fleet::peer::Publisher>>,
);

pub(crate) struct Interest {
    interests: Interests,
    guid: String,
    handle: String,
}

impl Interest {
    pub fn handle(&self) -> &str {
        &self.handle
    }

    pub fn close(&self) {
        let mut files = self.interests.0.lock().unwrap();
        if let Some(opens) = files.get_mut(&self.guid) {
            opens.remove(&self.handle);
            if opens.is_empty() {
                files.remove(&self.guid);
            }
        }
    }
}

impl Drop for Interest {
    fn drop(&mut self) {
        self.close();
    }
}

impl Interests {
    pub fn active(&self) -> bool {
        self.1.get().is_some() || !self.0.lock().unwrap().is_empty()
    }

    pub(crate) fn set_publisher(&self, publisher: crate::fleet::peer::Publisher) {
        let _ = self.1.set(publisher);
    }

    fn register(&self, guid: &str, handle: String, to: Destination) -> Interest {
        self.0
            .lock()
            .unwrap()
            .entry(guid.into())
            .or_default()
            .insert(handle.clone(), to);
        Interest {
            interests: self.clone(),
            guid: guid.into(),
            handle,
        }
    }

    pub fn register_remote(
        &self,
        connection: WorkConnection,
        guid: &str,
        handle: &str,
    ) -> Interest {
        self.register(guid, handle.into(), Destination::Remote(connection))
    }

    pub fn register_local(&self, owner: &str, guid: &str, changes: ChangeSender) -> Interest {
        self.register(
            guid,
            uuid::Uuid::new_v4().to_string(),
            Destination::Local {
                owner: owner.into(),
                changes,
            },
        )
    }

    pub fn changed(&self, ctx: &OperationContext, guid: &str, data: bool) {
        self.notify(ctx, guid, data, None);
    }

    pub fn changed_by(&self, ctx: &OperationContext, guid: &str, data: bool, writer: &str) {
        self.notify(ctx, guid, data, Some(writer));
    }

    fn notify(&self, ctx: &OperationContext, guid: &str, data: bool, writer: Option<&str>) {
        if let Some(publisher) = self.1.get() {
            publisher.modified(ctx, guid);
        }
        // Queue while holding the registry lock so a completed close removes
        // the open even if a separate operation still pins its descriptor.
        let files = self.0.lock().unwrap();
        let Some(opens) = files.get(guid) else { return };
        for (handle, to) in opens {
            if writer == Some(handle.as_str()) {
                continue;
            }
            let notice = pb::FileChange {
                guid: guid.into(),
                correlation_id: ctx.id().to_string(),
                data_changed: data,
                metadata_changed: true,
                recipient_handle: handle.clone(),
                writer_node: ctx.origin_node().map(str::to_owned),
            };
            match to {
                Destination::Remote(connection) if !connection.is_closed() => {
                    if connection.notify(notice.encode_to_vec()).is_err() {
                        log(
                            ctx,
                            connection.peer_id(),
                            "notification delivery failed",
                            Severity::Warning,
                            Some(&notice),
                        );
                    }
                }
                Destination::Remote(_) => {}
                Destination::Local { owner, changes } => {
                    publish_change(changes, ctx, owner, notice)
                }
            }
        }
    }
}

fn publish_change(
    changes: &ChangeSender,
    ctx: &OperationContext,
    owner: &str,
    change: pb::FileChange,
) {
    log(ctx, owner, "file changed", Severity::Info, Some(&change));
    // No receivers is normal; subscribing later never replays past hints.
    let _ = changes.send(crate::store::RemoteChange {
        owner_node: owner.into(),
        change,
    });
}

fn log(
    ctx: &OperationContext,
    peer: &str,
    msg: &str,
    level: Severity,
    change: Option<&pb::FileChange>,
) {
    if let Some(l) = telemetry::global().filter(|l| l.enabled(level)) {
        let mut e = Event::new(level, "work.connector", msg);
        e.operation = Some("work".into());
        e.fields.insert("peer_node".into(), peer.into());
        if let Some(c) = change {
            e.fields.insert("guid".into(), c.guid.as_str().into());
            if let Some(node) = &c.writer_node {
                e.fields.insert("writer_node".into(), node.as_str().into());
            }
            e.fields
                .insert("data_changed".into(), c.data_changed.into());
            e.fields
                .insert("metadata_changed".into(), c.metadata_changed.into());
        }
        l.emit_in(ctx, e);
    }
}

/// Shared by the process's Store and owner-side handler.
pub struct Application {
    service: OnceLock<Weak<super::service::PunkFsService>>,
    changes: ChangeSender,
    held: Mutex<HashMap<(String, uuid::Uuid, String), String>>,
}
impl Application {
    pub(crate) fn new(
        changes: tokio::sync::broadcast::Sender<crate::store::RemoteChange>,
    ) -> Arc<Self> {
        Arc::new(Self {
            service: OnceLock::new(),
            changes,
            held: Mutex::default(),
        })
    }
    pub(crate) fn attach(
        &self,
        service: &Arc<super::service::PunkFsService>,
    ) -> Result<(), &'static str> {
        self.service
            .set(Arc::downgrade(service))
            .map_err(|_| "work service already attached")
    }
    pub(crate) fn hold(
        self: &Arc<Self>,
        connection: &WorkConnection,
        guid: &str,
        handle: &str,
    ) -> Result<WorkOpen, Status> {
        let key = (
            connection.peer_id().to_owned(),
            connection.generation(),
            handle.to_owned(),
        );
        let mut held = self.held.lock().unwrap();
        if connection.is_closed() {
            return Err(Status::unavailable("work connection closed during open"));
        }
        held.insert(key.clone(), guid.to_owned());
        Ok(WorkOpen {
            application: self.clone(),
            key,
        })
    }
}
pub(crate) struct WorkOpen {
    application: Arc<Application>,
    key: (String, uuid::Uuid, String),
}
impl WorkOpen {
    pub fn close(&self) -> bool {
        self.application
            .held
            .lock()
            .unwrap()
            .remove(&self.key)
            .is_some()
    }
}
impl Drop for WorkOpen {
    fn drop(&mut self) {
        self.close();
    }
}

pub(crate) fn new_hub(node: &str, app: &Arc<Application>) -> Arc<WorkHub> {
    WorkHub::new(node, app.clone())
}

pub(crate) fn transport_status(err: jackrabbit::work::WorkError) -> Status {
    use jackrabbit::work::WorkError::*;
    match err {
        Closed | Transport(_) => Status::unavailable(err.to_string()),
        Busy | Timeout | PayloadTooLarge | InvalidPeer | InvalidEndpoint => {
            let errno = match err {
                Busy => libc::EAGAIN,
                Timeout => libc::ETIMEDOUT,
                PayloadTooLarge => libc::EMSGSIZE,
                _ => libc::EINVAL,
            };
            let mut status = Status::new(tonic::Code::Unknown, err.to_string());
            status.metadata_mut().insert("x-punkfs-errno", errno.into());
            status
        }
    }
}

pub(crate) async fn call<T: Message, R: Message + Default>(
    connection: &WorkConnection,
    ctx: &OperationContext,
    op: WorkOp,
    guid: &str,
    body: T,
) -> Result<tonic::Response<R>, Status> {
    if connection.is_closed() {
        return Err(Status::unavailable("work connection closed"));
    }
    let (actor_node, actor_uid, actor_gid) = ctx.work_actor();
    let req = WorkRequest {
        operation: op as i32,
        guid: guid.into(),
        payload: body.encode_to_vec(),
        correlation_id: ctx.id().to_string(),
        actor_node,
        actor_uid,
        actor_gid,
    };
    let raw = connection
        .request(req.encode_to_vec())
        .await
        .map_err(transport_status)?;
    let response = WorkResponse::decode(raw.as_slice())
        .map_err(|_| Status::internal("invalid work response"))?;
    if response.code != 0 {
        let mut status = Status::new(tonic::Code::from_i32(response.code), response.message);
        if let Some(errno) = response.errno {
            if let Ok(v) = errno.to_string().parse() {
                status.metadata_mut().insert("x-punkfs-errno", v);
            }
        }
        return Err(status);
    }
    let value = R::decode(response.payload.as_slice())
        .map_err(|_| Status::internal("invalid work response payload"))?;
    Ok(ctx.response(value))
}

pub(crate) async fn release_on_drop(
    connection: &WorkConnection,
    ctx: &OperationContext,
    handle: String,
    guid: &str,
) {
    let result = call::<_, pb::ReleaseFileResponse>(
        connection,
        ctx,
        WorkOp::Release,
        guid,
        pb::ReleaseFileRequest { handle },
    )
    .await;
    if result.is_err() {
        log(
            ctx,
            connection.peer_id(),
            "dropped open could not be released",
            Severity::Warning,
            None,
        );
    }
}

#[tonic::async_trait]
impl Handler for Application {
    async fn request(&self, connection: WorkConnection, payload: Vec<u8>) -> Vec<u8> {
        let result = self.dispatch(connection, payload).await;
        let response = match result {
            Ok(payload) => WorkResponse {
                payload,
                code: 0,
                message: String::new(),
                errno: None,
            },
            Err(status) => WorkResponse {
                payload: vec![],
                code: status.code() as i32,
                message: status.message().to_owned(),
                errno: status
                    .metadata()
                    .get("x-punkfs-errno")
                    .and_then(|v| v.to_str().ok()?.parse().ok()),
            },
        };
        response.encode_to_vec()
    }
    fn notification(&self, connection: &WorkConnection, payload: Vec<u8>) {
        let Ok(change) = pb::FileChange::decode(payload.as_slice()) else {
            log(
                &OperationContext::new(),
                connection.peer_id(),
                "invalid work notification",
                Severity::Warning,
                None,
            );
            return;
        };
        let Ok(ctx) = OperationContext::from_id(&change.correlation_id) else {
            log(
                &OperationContext::new(),
                connection.peer_id(),
                "invalid notification correlation",
                Severity::Warning,
                None,
            );
            return;
        };
        let key = (
            connection.peer_id().to_owned(),
            connection.generation(),
            change.recipient_handle.clone(),
        );
        let held = self.held.lock().unwrap();
        if connection.is_closed() || held.get(&key) != Some(&change.guid) {
            return;
        }
        publish_change(&self.changes, &ctx, connection.peer_id(), change);
    }
    fn disconnected(&self, peer: &str, generation: uuid::Uuid) {
        self.held
            .lock()
            .unwrap()
            .retain(|(p, g, _), _| p != peer || *g != generation);
        if let Some(service) = self.service.get().and_then(Weak::upgrade) {
            service.work_disconnected(peer, generation);
        }
        let ctx = OperationContext::new();
        log(
            &ctx,
            peer,
            "work connection disconnected",
            Severity::Warning,
            None,
        );
    }
}
impl Application {
    async fn dispatch(
        &self,
        connection: WorkConnection,
        payload: Vec<u8>,
    ) -> Result<Vec<u8>, Status> {
        if connection.is_closed() {
            return Err(Status::unavailable("work connection closed"));
        }
        let work = WorkRequest::decode(payload.as_slice())
            .map_err(|_| Status::invalid_argument("invalid work request"))?;
        if uuid::Uuid::parse_str(&work.guid).is_err() {
            return Err(Status::invalid_argument(
                "work operation requires a valid file GUID",
            ));
        }
        let ctx = OperationContext::from_work(
            &work.correlation_id,
            work.actor_node,
            work.actor_uid,
            work.actor_gid,
            connection.peer_id(),
        )?;
        let service = self
            .service
            .get()
            .and_then(Weak::upgrade)
            .ok_or_else(|| Status::unavailable("work owner unavailable"))?;
        macro_rules! invoke {
            ($body:expr,$method:ident) => {{
                let mut req: Request<_> = ctx.request($body);
                req.extensions_mut().insert(WorkGuid(work.guid));
                req.extensions_mut().insert(connection);
                service
                    .$method(req)
                    .await
                    .map(|r| r.into_inner().encode_to_vec())
            }};
        }
        macro_rules! decode {
            ($ty:ty) => {
                <$ty>::decode(work.payload.as_slice())
                    .map_err(|_| Status::invalid_argument("invalid work payload"))?
            };
        }
        macro_rules! held {
            ($ty:ty,$method:ident) => {{
                let mut body = decode!($ty);
                if body.handle.is_empty() {
                    return Err(Status::invalid_argument(
                        "work operation requires an open handle",
                    ));
                }
                body.path.clear(); // An optional name never participates in handle I/O.
                invoke!(body, $method)
            }};
        }
        match WorkOp::try_from(work.operation) {
            Ok(WorkOp::Open) => {
                let body = decode!(pb::OpenFileRequest);
                if !body.guid.is_empty() && body.guid != work.guid {
                    return Err(Status::invalid_argument("conflicting open GUIDs"));
                }
                invoke!(body, open_file)
            }
            Ok(WorkOp::Read) => held!(pb::ReadFileRequest, read_file),
            Ok(WorkOp::Write) => held!(pb::WriteFileRequest, write_file),
            Ok(WorkOp::Getattr) => held!(pb::GetAttrRequest, get_attr),
            Ok(WorkOp::Setattr) => held!(pb::SetAttrRequest, set_attr),
            Ok(WorkOp::Fsync) => held!(pb::FsyncFileRequest, fsync_file),
            Ok(WorkOp::Release) => invoke!(decode!(pb::ReleaseFileRequest), release_file),
            _ => Err(Status::unimplemented("unknown work operation")),
        }
    }
}
