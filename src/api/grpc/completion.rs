//! The service boundary owns validation, timing and the single completion.
//! Handlers keep their normal early returns. Only the explicit projections
//! below can enter the audit trail; never serialize a protobuf request.
use super::{PunkFs, PunkFsService};
use crate::punk_fs::*;
use crate::telemetry::{Completion, CompletionFields, OperationContext};
use tonic::{Request, Response, Status};

struct Call<'a> {
    timer: Option<Completion>,
    ctx: &'a OperationContext,
    node: &'a str,
    operation: &'static str,
}

impl Call<'_> {
    fn finish(&mut self, result: &'static str, fields: impl FnOnce(&mut CompletionFields)) {
        if let Some(timer) = self.timer.take() {
            timer.finish(
                self.ctx,
                "rpc_server",
                self.operation,
                self.node,
                result,
                fields,
            );
        }
    }
    fn error(&mut self, status: &Status) {
        self.finish("error", |e| {
            e.grpc_code = Some(status.code());
            if let Some(errno) = status
                .metadata()
                .get("x-punkfs-errno")
                .and_then(|v| v.to_str().ok()?.parse::<i32>().ok())
            {
                e.errno = Some(errno);
            }
        });
    }
}

impl Drop for Call<'_> {
    fn drop(&mut self) {
        // A cancelled handler can leave backing work in flight; it didn't reply.
        self.finish("cancelled", |_| {});
    }
}

pub(super) fn rejected(
    timer: Option<Completion>,
    ctx: &OperationContext,
    node: &str,
    operation: &'static str,
    status: &Status,
) {
    Call {
        timer,
        ctx,
        node,
        operation,
    }
    .error(status);
}

fn path(ctx: &OperationContext, value: &str) {
    if !value.is_empty() && value != crate::grpc::HANDLE_PATH {
        ctx.observe_path(value);
    }
}
fn attr(e: &mut CompletionFields, value: Option<&FileAttr>) {
    e.guid = value.map(|a| a.guid.clone());
}
fn bytes(e: &mut CompletionFields, n: u64) {
    e.bytes = Some(n);
}

// Each method specifies only its handler and the safe fields to observe on
// ingress / success. Unknown handles have no object; resolved handles supply
// their identity when the handler actually obtains the open description.
macro_rules! methods {
    ($( $method:ident $handler:ident ( $req:ident => $resp:ident ) |$ctx:ident,$r:ident| $before:expr, |$e:ident,$v:ident| $after:expr; )*) => {
        #[tonic::async_trait]
        impl PunkFs for PunkFsService {
            $(async fn $method(&self, req: Request<$req>) -> Result<Response<$resp>, Status> {
                let timer=Completion::start();
                let node=self.backing.node_id();
                let op=stringify!($method);
                let ctx=OperationContext::from_request(&req).inspect_err(|status| {
                    if timer.is_some() { rejected(timer, &OperationContext::new(), node, op,status); }
                })?;
                let Some(timer)=timer else {return self.$handler(req,ctx).await;};
                let ctx=ctx.capture_subject(true);
                let ($ctx,$r)=(&ctx,req.get_ref());
                $before;
                let mut call=Call {timer:Some(timer),ctx:&ctx,node,operation:op};
                let response=self.$handler(req,ctx.clone()).await;
                match &response {
                    Ok(response) => call.finish("ok", |$e| { let $v=response.get_ref(); $after; }),
                    Err(status) => call.error(status),
                }
                response
            })*
        }
    };
}
methods! {
    list_directory serve_list_directory(ListDirectoryRequest => ListDirectoryResponse) |c,r| path(c,&r.path), |e,v| { e.entry_count = Some(v.entries.len() as u64); };
    get_attr serve_get_attr(GetAttrRequest => GetAttrResponse) |c,r| if r.handle.is_empty(){path(c,&r.path)}, |e,v| attr(e,v.attr.as_ref());
    read_link serve_read_link(ReadLinkRequest => ReadLinkResponse) |c,r| path(c,&r.path), |_e,_v| ();
    open_file serve_open_file(OpenFileRequest => OpenFileResponse) |c,r| path(c,&r.path), |_e,_v| ();
    release_file serve_release_file(ReleaseFileRequest => ReleaseFileResponse) |_c,_r| (), |_e,_v| ();
    read_file serve_read_file(ReadFileRequest => ReadFileResponse) |c,r| if r.handle.is_empty(){path(c,&r.path)}, |e,v| bytes(e,v.data.len() as u64);
    write_file serve_write_file(WriteFileRequest => WriteFileResponse) |c,r| if r.handle.is_empty(){path(c,&r.path)}, |e,v| bytes(e,v.written as u64);
    fsync_file serve_fsync_file(FsyncFileRequest => FsyncFileResponse) |c,r| if r.handle.is_empty(){path(c,&r.path)}, |_e,_v| ();
    set_attr serve_set_attr(SetAttrRequest => SetAttrResponse) |c,r| if r.handle.is_empty(){path(c,&r.path)}, |e,v| attr(e,v.attr.as_ref());
    get_xattr serve_get_xattr(XattrRequest => XattrResponse) |c,r| path(c,&r.path), |_e,_v| ();
    list_xattr serve_list_xattr(XattrRequest => XattrResponse) |c,r| path(c,&r.path), |e,v| { e.bytes = Some(v.value.len() as u64); e.xattr_count = Some(v.value.iter().filter(|byte| **byte == 0).count() as u64); };
    set_xattr serve_set_xattr(XattrRequest => XattrResponse) |c,r| path(c,&r.path), |_e,_v| ();
    remove_xattr serve_remove_xattr(XattrRequest => XattrResponse) |c,r| path(c,&r.path), |_e,_v| ();
    stat_fs serve_stat_fs(StatFsRequest => StatFsResponse) |_c,_r| (), |_e,_v| ();
    remove_file serve_remove_file(RemoveFileRequest => RemoveFileResponse) |c,r| path(c,&r.path), |_e,_v| ();
    remove_dir serve_remove_dir(RemoveDirRequest => RemoveDirResponse) |c,r| path(c,&r.path), |_e,_v| ();
    rename serve_rename(RenameRequest => RenameResponse) |c,r| { path(c,&r.old_path); c.observe_destination(&r.new_path); }, |_e,_v| ();
    shutdown serve_shutdown(ShutdownRequest => ShutdownResponse) |_c,_r| (), |_e,_v| ();
}
