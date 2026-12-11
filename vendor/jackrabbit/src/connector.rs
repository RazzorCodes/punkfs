use super::Message;
use std::{future::Future, sync::Arc};

/// Result for a single recipient. Only Admitted confirms remote admission.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    Admitted,
    Rejected,
    Offline,
    Full,
    /// Handoff started; remote receipt cannot be ruled out. Never automatically retry.
    Unknown,
}

/// A lane calls `deliver` serially. Implementations must not block the event loop.
/// Deadline or lane replacement can cancel the future and retire the connector.
pub trait Connector: Send + 'static {
    fn deliver(&mut self, message: Arc<Message>) -> impl Future<Output = Outcome> + Send;
}
