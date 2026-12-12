//! A mount-side reference to an already opened file. No operation on it
//! consults the catalog or re-resolves a pathname.
use std::future::Future;
use std::sync::Arc;

use super::{Local, NodeConn, RpcEvent, SetattrChanges, StoreError, attr_from_proto, rpc};
use crate::core::backing::OpenFile;
use crate::core::types::FileAttrData;
use crate::grpc::work;
use crate::punk_fs::{self as pb};
use crate::telemetry::{Completion, OperationContext};
use tokio::runtime::Runtime;

pub struct FileDescription {
    target: Target,
}

enum Target {
    Local(Arc<Local>, OpenFile, work::Interest),
    Remote(Remote),
}

struct Remote {
    interest: work::WorkOpen,
    conn: Arc<NodeConn>,
    connection: jackrabbit::work::WorkConnection,
    rt: Arc<Runtime>,
    handle: String,
    caller_node: String,
    path: String,
    guid: String,
}

impl Remote {
    fn call<T>(
        &self,
        ctx: &OperationContext,
        op: &'static str,
        future: impl Future<Output = Result<tonic::Response<T>, tonic::Status>>,
        bytes: impl FnOnce(&T) -> Option<u64>,
    ) -> Result<T, StoreError> {
        // A held descriptor belongs to its work generation. Loss of the
        // independent discovery/control link must not orphan a valid release.
        let response = self.rt.block_on(rpc(
            future,
            Completion::start(),
            RpcEvent {
                ctx,
                op,
                node: &self.caller_node,
                peer: &self.conn.node_id,
                path: Some(&self.path),
                guid: Some(&self.guid),
            },
            bytes,
        ))?;
        self.conn.touch();
        Ok(response.into_inner())
    }
}

impl Drop for Remote {
    fn drop(&mut self) {
        // Normal FUSE release already removed this interest and sent Release.
        // A Store consumer can also drop its description directly.
        if !self.interest.close() || self.connection.is_closed() {
            return;
        }
        let connection = self.connection.clone();
        let handle = self.handle.clone();
        let guid = self.guid.clone();
        self.rt.spawn(async move {
            let ctx = OperationContext::new();
            work::release_on_drop(&connection, &ctx, handle, &guid).await;
        });
    }
}

impl FileDescription {
    /// Opaque identity that matches `FileChange::recipient_handle` for this open.
    pub fn notification_handle(&self) -> &str {
        match &self.target {
            Target::Local(_, _, interest) => interest.handle(),
            Target::Remote(remote) => &remote.handle,
        }
    }

    /// Owner and immutable identity captured when the file was opened.
    pub(crate) fn opened_identity(&self) -> (&str, &str, &str) {
        match &self.target {
            Target::Local(local, file, _) => (local.node_id(), file.opened_path(), file.guid()),
            Target::Remote(remote) => (&remote.conn.node_id, &remote.path, &remote.guid),
        }
    }

    pub(super) fn local(
        local: Arc<Local>,
        file: OpenFile,
        changes: tokio::sync::broadcast::Sender<super::RemoteChange>,
    ) -> Self {
        let interest =
            local
                .backing
                .interests
                .register_local(local.node_id(), file.guid(), changes);
        Self {
            target: Target::Local(local, file, interest),
        }
    }

    pub(super) fn remote(
        work: crate::grpc::work::WorkOpen,
        connection: jackrabbit::work::WorkConnection,
        conn: Arc<NodeConn>,
        rt: Arc<Runtime>,
        handle: String,
        caller_node: String,
        path: String,
        guid: String,
    ) -> Result<Self, StoreError> {
        if handle.is_empty() {
            return Err(StoreError::Io("owner returned an empty file handle".into()));
        }
        Ok(Self {
            target: Target::Remote(Remote {
                interest: work,
                connection,
                conn,
                rt,
                handle,
                caller_node,
                path,
                guid,
            }),
        })
    }

    pub(crate) fn read(
        &self,
        ctx: &OperationContext,
        offset: u64,
        length: u32,
    ) -> Result<Vec<u8>, StoreError> {
        match &self.target {
            Target::Local(local, file, _) => local.file_io(ctx, "read", file.read(offset, length)),
            Target::Remote(r) => Ok(r
                .call(
                    ctx,
                    "read_file",
                    crate::grpc::work::call::<_, pb::ReadFileResponse>(
                        &r.connection,
                        ctx,
                        crate::punk_fs::WorkOp::Read,
                        &r.guid,
                        pb::ReadFileRequest {
                            offset,
                            length,
                            handle: r.handle.clone(),
                            path: String::new(),
                        },
                    ),
                    |response| Some(response.data.len() as u64),
                )?
                .data),
        }
    }

    pub(crate) fn write(
        &self,
        ctx: &OperationContext,
        offset: u64,
        data: &[u8],
        flags: i32,
    ) -> Result<u32, StoreError> {
        match &self.target {
            Target::Local(local, file, interest) => {
                let n = local.file_io(ctx, "write", file.write(offset, data, Some(flags)))?;
                if n > 0 {
                    local
                        .backing
                        .interests
                        .changed_by(ctx, file.guid(), true, interest.handle());
                }
                Ok(n)
            }
            Target::Remote(r) => Ok(r
                .call(
                    ctx,
                    "write_file",
                    crate::grpc::work::call::<_, pb::WriteFileResponse>(
                        &r.connection,
                        ctx,
                        crate::punk_fs::WorkOp::Write,
                        &r.guid,
                        pb::WriteFileRequest {
                            offset,
                            data: data.to_vec(),
                            flags: Some(flags),
                            handle: r.handle.clone(),
                            path: String::new(),
                        },
                    ),
                    |response| Some(response.written as u64),
                )?
                .written),
        }
    }

    pub(crate) fn fsync(&self, ctx: &OperationContext, datasync: bool) -> Result<(), StoreError> {
        match &self.target {
            Target::Local(local, file, _) => local.file_io(ctx, "fsync", file.fsync(datasync)),
            Target::Remote(r) => r
                .call(
                    ctx,
                    "fsync_file",
                    crate::grpc::work::call::<_, pb::FsyncFileResponse>(
                        &r.connection,
                        ctx,
                        crate::punk_fs::WorkOp::Fsync,
                        &r.guid,
                        pb::FsyncFileRequest {
                            datasync,
                            handle: r.handle.clone(),
                            path: String::new(),
                        },
                    ),
                    |_| None,
                )
                .map(|_| ()),
        }
    }

    pub(crate) fn attr(&self, ctx: &OperationContext) -> Result<FileAttrData, StoreError> {
        match &self.target {
            Target::Local(local, file, _) => local.file_io(ctx, "fgetattr", file.attr()),
            Target::Remote(r) => decode_attr(
                r.call(
                    ctx,
                    "get_attr",
                    crate::grpc::work::call::<_, pb::GetAttrResponse>(
                        &r.connection,
                        ctx,
                        crate::punk_fs::WorkOp::Getattr,
                        &r.guid,
                        pb::GetAttrRequest {
                            handle: r.handle.clone(),
                            path: String::new(),
                        },
                    ),
                    |_| None,
                )?
                .attr,
            ),
        }
    }

    pub(crate) fn setattr(
        &self,
        ctx: &OperationContext,
        c: SetattrChanges,
    ) -> Result<FileAttrData, StoreError> {
        match &self.target {
            Target::Local(local, file, interest) => {
                let attr = local.file_io(ctx, "fsetattr", file.setattr(c))?;
                local.backing.interests.changed_by(
                    ctx,
                    file.guid(),
                    c.size.is_some(),
                    interest.handle(),
                );
                Ok(attr)
            }
            Target::Remote(r) => decode_attr(
                r.call(
                    ctx,
                    "set_attr",
                    crate::grpc::work::call::<_, pb::SetAttrResponse>(
                        &r.connection,
                        ctx,
                        crate::punk_fs::WorkOp::Setattr,
                        &r.guid,
                        pb::SetAttrRequest {
                            handle: r.handle.clone(),
                            mode: c.mode,
                            uid: c.uid,
                            gid: c.gid,
                            size: c.size,
                            accessed_unix: c.accessed_unix,
                            modified_unix: c.modified_unix,
                            accessed_nanos: c.accessed_nanos,
                            modified_nanos: c.modified_nanos,
                            path: String::new(),
                        },
                    ),
                    |_| None,
                )?
                .attr,
            ),
        }
    }

    pub(crate) fn release(&self, ctx: &OperationContext) -> Result<(), StoreError> {
        match &self.target {
            Target::Local(local, _, interest) => {
                interest.close();
                local.file_io(ctx, "release", Ok(()))
            }
            Target::Remote(r) => {
                r.interest.close();
                r.call(
                    ctx,
                    "release_file",
                    crate::grpc::work::call::<_, pb::ReleaseFileResponse>(
                        &r.connection,
                        ctx,
                        crate::punk_fs::WorkOp::Release,
                        &r.guid,
                        pb::ReleaseFileRequest {
                            handle: r.handle.clone(),
                        },
                    ),
                    |_| None,
                )
                .map(|_| ())
            }
        }
    }
}

fn decode_attr(attr: Option<pb::FileAttr>) -> Result<FileAttrData, StoreError> {
    attr.map(attr_from_proto)
        .ok_or_else(|| StoreError::Io("owner omitted file attributes".into()))
}
