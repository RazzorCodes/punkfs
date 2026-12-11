use super::{Connector, Message, Outcome};
use std::{sync::Arc, time::Duration};
use tokio::{
    sync::{mpsc, oneshot},
    time::timeout,
};

struct Work {
    message: Arc<Message>,
    result: oneshot::Sender<Outcome>,
}

/// One recipient's handoff result, independent of any application reply.
pub struct Receipt {
    pending: oneshot::Receiver<Outcome>,
    settled: Option<Outcome>,
}
impl Receipt {
    pub fn channel() -> (oneshot::Sender<Outcome>, Self) {
        let (tx, pending) = oneshot::channel();
        (
            tx,
            Self {
                pending,
                settled: None,
            },
        )
    }
    pub fn settled(&self) -> Option<Outcome> {
        self.settled
    }
    pub async fn outcome(&mut self) -> Outcome {
        if let Some(value) = self.settled {
            return value;
        }
        let value = (&mut self.pending).await.unwrap_or(Outcome::Unknown);
        self.settled = Some(value);
        value
    }
}

/// Nonblocking lane interface used by the bus; independent of the transport.
pub trait Route {
    fn offer(&self, message: Arc<Message>) -> Receipt;
}

/// A bounded FIFO of offers feeding one serial connector. No thread is created.
pub struct Lane {
    queue: mpsc::Sender<Work>,
    // Dropping this sender retires this generation, including on replacement.
    _stop: oneshot::Sender<()>,
    worker: tokio::task::JoinHandle<()>,
}

impl Lane {
    /// Must be called inside a Tokio runtime. `capacity` is positive and excludes the active handoff.
    pub fn new(mut connector: impl Connector, capacity: usize, deadline: Duration) -> Self {
        let (queue, mut inbox) = mpsc::channel::<Work>(capacity);
        let (stop_tx, mut stop) = oneshot::channel();
        let worker = tokio::spawn(async move {
            loop {
                let work = tokio::select! { biased;
                    _ = &mut stop => break,
                    w = inbox.recv() => match w { Some(w) => w, None => break },
                };
                let outcome = tokio::select! { biased;
                    _ = &mut stop => Outcome::Unknown,
                    r = timeout(deadline, connector.deliver(work.message)) => r.unwrap_or(Outcome::Unknown),
                };
                let _ = work.result.send(outcome);
                if matches!(outcome, Outcome::Offline | Outcome::Unknown) {
                    break;
                }
            }
            inbox.close();
            while let Some(work) = inbox.recv().await {
                let _ = work.result.send(Outcome::Offline);
            }
        });
        Self {
            queue,
            worker,
            _stop: stop_tx,
        }
    }

    /// Stop taking offers; allow existing offers to finish until the deadline.
    /// Dropping the lane without calling this retires it immediately instead.
    pub async fn drain(self, deadline: Duration) -> bool {
        drop(self.queue);
        matches!(timeout(deadline, self.worker).await, Ok(Ok(())))
    }
}

impl Route for Lane {
    fn offer(&self, message: Arc<Message>) -> Receipt {
        use mpsc::error::TrySendError::*;
        let (result, receipt) = Receipt::channel();
        match self.queue.try_send(Work { message, result }) {
            Err(Full(w)) => {
                let _ = w.result.send(Outcome::Full);
            }
            Err(Closed(w)) => {
                let _ = w.result.send(Outcome::Offline);
            }
            Ok(()) => (),
        }
        receipt
    }
}
