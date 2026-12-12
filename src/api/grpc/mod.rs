//! grpc side of punkfs: the service implementing the generated protocol.
//!
//! The generated message/service bindings themselves are re-exported at the
//! crate root as [`crate::punk_fs`].
pub mod service;
mod standalone_names;
pub(crate) mod work;
pub(crate) const CALLER: &str = "punkfs-caller-node-bin";

use tonic::metadata::{Binary, MetadataValue};
use tonic::service::Interceptor;
use tonic::{Request, Status};

// A routing check for cooperative peers, not authentication. Check every RPC
// because tonic can reconnect a channel after an address has changed hands.
const TARGET: &str = "punkfs-target-node-bin";

// Older owners ignore the handle field. An intentionally invalid path keeps
// them from applying a handle request to the backing root (empty path).
pub(crate) const HANDLE_PATH: &str = "/..";

#[derive(Clone, Debug, Default)]
pub(crate) struct Target(Option<MetadataValue<Binary>>, Option<MetadataValue<Binary>>);

impl Target {
    pub(crate) fn new(node: &str) -> Self {
        Self(Some(MetadataValue::from_bytes(node.as_bytes())), None)
    }
}

impl Target {
    pub(crate) fn from_node(mut self, caller: &str) -> Self {
        self.1 = Some(MetadataValue::from_bytes(caller.as_bytes()));
        self
    }
}
impl Interceptor for Target {
    fn call(&mut self, mut request: Request<()>) -> Result<Request<()>, Status> {
        if let Some(node) = &self.0 {
            request.metadata_mut().insert_bin(TARGET, node.clone());
        }
        if let Some(node) = &self.1 {
            request.metadata_mut().insert_bin(CALLER, node.clone());
        }
        Ok(request)
    }
}

/// Reject an RPC intended for a different backing node, before it can do I/O.
#[allow(clippy::result_large_err)]
pub(crate) fn check_target<T>(request: &Request<T>, node: &str) -> Result<(), Status> {
    if let Some(target) = request.metadata().get_bin(TARGET)
        && target != MetadataValue::<Binary>::from_bytes(node.as_bytes())
    {
        return Err(Status::failed_precondition("wrong backing node"));
    }
    Ok(())
}
