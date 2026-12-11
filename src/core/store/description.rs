//! A mount-side reference to an already opened file. No operation on it
//! consults the catalog or re-resolves a pathname.
use std::future::Future;
use std::sync::Arc;

use super::{Local, NodeConn, RpcEvent, SetattrChanges, StoreError, attr_from_proto, rpc};
use crate::core::backing::OpenFile;
use crate::core::types::FileAttrData;
use crate::grpc::HANDLE_PATH;
use crate::punk_fs::{self as pb};
use crate::telemetry::{Completion, OperationContext};
use tokio::runtime::Runtime;

pub struct FileDescription {
    target: Target,
}

enum Target {
    Local(Arc<Local>, OpenFile),
    Remote(Remote),
}

struct Remote {
    conn: Arc<NodeConn>,
    mesh: Option<Arc<crate::fleet::jackrabbit::Mesh>>,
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
        if self
            .mesh
            .as_ref()
            .is_some_and(|m| !m.reachable(&self.conn.node_id, &self.conn.url))
        {
            return Err(StoreError::Inaccessible(self.conn.node_id.clone()));
        }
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

impl FileDescription {
    /// Owner and immutable identity captured when the file was opened.
    pub(crate) fn opened_identity(&self) -> (&str, &str, &str) {
        match &self.target {
            Target::Local(local, file) => (local.node_id(), file.opened_path(), file.guid()),
            Target::Remote(remote) => (&remote.conn.node_id, &remote.path, &remote.guid),
        }
    }

    pub(super) fn local(local: Arc<Local>, file: OpenFile) -> Self {
        Self {
            target: Target::Local(local, file),
        }
    }

    pub(super) fn remote(
        conn: Arc<NodeConn>,
        rt: Arc<Runtime>,
        mesh: Option<Arc<crate::fleet::jackrabbit::Mesh>>,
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
                conn,
                rt,
                mesh,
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
            Target::Local(local, file) => local.file_io(ctx, "read", file.read(offset, length)),
            Target::Remote(r) => Ok(r
                .call(
                    ctx,
                    "read_file",
                    r.conn
                        .client
                        .clone()
                        .read_file(ctx.request(pb::ReadFileRequest {
                            offset,
                            length,
                            handle: r.handle.clone(),
                            path: HANDLE_PATH.into(),
                        })),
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
            Target::Local(local, file) => {
                local.file_io(ctx, "write", file.write(offset, data, Some(flags)))
            }
            Target::Remote(r) => Ok(r
                .call(
                    ctx,
                    "write_file",
                    r.conn
                        .client
                        .clone()
                        .write_file(ctx.request(pb::WriteFileRequest {
                            offset,
                            data: data.to_vec(),
                            flags: Some(flags),
                            handle: r.handle.clone(),
                            path: HANDLE_PATH.into(),
                        })),
                    |response| Some(response.written as u64),
                )?
                .written),
        }
    }

    pub(crate) fn fsync(&self, ctx: &OperationContext, datasync: bool) -> Result<(), StoreError> {
        match &self.target {
            Target::Local(local, file) => local.file_io(ctx, "fsync", file.fsync(datasync)),
            Target::Remote(r) => r
                .call(
                    ctx,
                    "fsync_file",
                    r.conn
                        .client
                        .clone()
                        .fsync_file(ctx.request(pb::FsyncFileRequest {
                            datasync,
                            handle: r.handle.clone(),
                            path: HANDLE_PATH.into(),
                        })),
                    |_| None,
                )
                .map(|_| ()),
        }
    }

    pub(crate) fn attr(&self, ctx: &OperationContext) -> Result<FileAttrData, StoreError> {
        match &self.target {
            Target::Local(local, file) => local.file_io(ctx, "fgetattr", file.attr()),
            Target::Remote(r) => decode_attr(
                r.call(
                    ctx,
                    "get_attr",
                    r.conn
                        .client
                        .clone()
                        .get_attr(ctx.request(pb::GetAttrRequest {
                            handle: r.handle.clone(),
                            path: HANDLE_PATH.into(),
                        })),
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
            Target::Local(local, file) => local.file_io(ctx, "fsetattr", file.setattr(c)),
            Target::Remote(r) => decode_attr(
                r.call(
                    ctx,
                    "set_attr",
                    r.conn
                        .client
                        .clone()
                        .set_attr(ctx.request(pb::SetAttrRequest {
                            handle: r.handle.clone(),
                            mode: c.mode,
                            uid: c.uid,
                            gid: c.gid,
                            size: c.size,
                            accessed_unix: c.accessed_unix,
                            modified_unix: c.modified_unix,
                            accessed_nanos: c.accessed_nanos,
                            modified_nanos: c.modified_nanos,
                            path: HANDLE_PATH.into(),
                        })),
                    |_| None,
                )?
                .attr,
            ),
        }
    }

    pub(crate) fn release(&self, ctx: &OperationContext) -> Result<(), StoreError> {
        match &self.target {
            Target::Local(local, _) => local.file_io(ctx, "release", Ok(())),
            Target::Remote(r) => r
                .call(
                    ctx,
                    "release_file",
                    r.conn
                        .client
                        .clone()
                        .release_file(ctx.request(pb::ReleaseFileRequest {
                            handle: r.handle.clone(),
                        })),
                    |_| None,
                )
                .map(|_| ()),
        }
    }
}

fn decode_attr(attr: Option<pb::FileAttr>) -> Result<FileAttrData, StoreError> {
    attr.map(attr_from_proto)
        .ok_or_else(|| StoreError::Io("owner omitted file attributes".into()))
}
