//! Plaintext development transport. Call `open` on either an accepted or dialed socket.
use super::{Connector, Message, Outcome, Peer, Reply};
use serde::{Deserialize, Serialize};
use std::{io, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::TcpStream,
    sync::{mpsc, oneshot, watch},
    time::{Instant, sleep, sleep_until, timeout},
};

const VERSION: u8 = 4;
const PROBE_INTERVAL: Duration = Duration::from_secs(1);
const SILENCE_LIMIT: Duration = Duration::from_secs(5);
const FRAME_LIMIT: usize = 1024 * 1024;
const PAYLOAD_LIMIT: usize = 128 * 1024;
const SESSION_QUEUE: usize = 16;

#[derive(Serialize, Deserialize)]
enum Frame {
    Hello(u8, Peer),
    Ping,
    Pong,
    Delivery(Arc<Message>),
    Ack(String, bool),
    Reply(String, Vec<u8>),
}

/// Receiving a delivery never publishes it to other peers automatically.
pub enum Incoming {
    Delivery {
        from: String,
        message: Arc<Message>,
        respond: Responder,
    },
    Reply(Reply),
}

pub struct Responder {
    id: String,
    writer: mpsc::Sender<Frame>,
}
impl Responder {
    /// Queue one optional reply. This is not a remote delivery acknowledgement.
    pub fn reply(self, payload: Vec<u8>) -> io::Result<()> {
        if payload.len() > PAYLOAD_LIMIT {
            return Err(invalid("reply too large"));
        }
        self.writer
            .try_send(Frame::Reply(self.id, payload))
            .map_err(|e| match e {
                mpsc::error::TrySendError::Full(_) => io::ErrorKind::WouldBlock.into(),
                mpsc::error::TrySendError::Closed(_) => io::ErrorKind::BrokenPipe.into(),
            })
    }
}

pub struct TcpConnector {
    writer: mpsc::Sender<Frame>,
    acks: mpsc::Receiver<(String, bool)>,
    _stop: oneshot::Sender<()>,
}

impl TcpConnector {
    /// Resolves on EOF, heartbeat expiry, or local session teardown.
    pub fn closed(&self) -> impl std::future::Future<Output = ()> + Send + 'static {
        let writer = self.writer.clone();
        async move { writer.closed().await }
    }
}

/// Only a round trip proves that traffic is flowing in both directions. This timer
/// never cancels a partial frame read or occupies the application handoff slot.
async fn heartbeat(writer: &mpsc::Sender<Frame>, mut confirmed: watch::Receiver<Instant>) {
    loop {
        let expires = *confirmed.borrow_and_update() + SILENCE_LIMIT;
        loop {
            tokio::select! { biased;
                result = confirmed.changed() => { if result.is_err() { return; } break; }
                _ = sleep_until(expires) => return,
                _ = sleep(PROBE_INTERVAL) => { let _ = writer.try_send(Frame::Ping); }
            }
        }
    }
}

impl Connector for TcpConnector {
    async fn deliver(&mut self, message: Arc<Message>) -> Outcome {
        if !valid_message(&message) {
            return Outcome::Rejected;
        }
        let id = message.id.clone();
        if self.writer.send(Frame::Delivery(message)).await.is_err() {
            return Outcome::Offline;
        }
        match self.acks.recv().await {
            Some((got, admitted)) if got == id => {
                if admitted {
                    Outcome::Admitted
                } else {
                    Outcome::Rejected
                }
            }
            _ => Outcome::Unknown,
        }
    }
}

/// `expected` is a configured peer ID, not an authentication credential. The caller
/// owns listening, dialing, and re-enrollment. No global listener or registry.
pub async fn open(
    stream: TcpStream,
    local: &Peer,
    expected: &str,
    inbox: mpsc::Sender<Incoming>,
    deadline: Duration,
) -> io::Result<(Peer, TcpConnector)> {
    open_matching(stream, local, |id| id == expected, inbox, deadline).await
}

/// Accept a session against the listener's configured peer IDs. As with `open`,
/// matching a hello is a routing check, not authentication.
pub async fn open_matching(
    stream: TcpStream,
    local: &Peer,
    allowed: impl FnOnce(&str) -> bool,
    inbox: mpsc::Sender<Incoming>,
    deadline: Duration,
) -> io::Result<(Peer, TcpConnector)> {
    if !valid_peer(local) {
        return Err(invalid("invalid local peer"));
    }
    stream.set_nodelay(true)?;
    let (mut reader, mut writer) = stream.into_split();
    let hello = Frame::Hello(VERSION, local.clone());
    let (_, remote) = timeout(deadline, async {
        tokio::try_join!(write_frame(&mut writer, &hello), read_frame(&mut reader))
    })
    .await??;
    let remote = match remote {
        Frame::Hello(VERSION, p) if p.id != local.id && valid_peer(&p) && allowed(&p.id) => p,
        _ => return Err(invalid("unexpected peer or protocol version")),
    };
    let (out, mut frames) = mpsc::channel(SESSION_QUEUE);
    let (ack_tx, acks) = mpsc::channel(1);
    let (stop_tx, stop) = oneshot::channel();
    let peer_id = remote.id.clone();
    let local = local.clone();
    let tx = out.clone();
    tokio::spawn(async move {
        let write = async {
            while let Some(frame) = frames.recv().await {
                timeout(deadline, write_frame(&mut writer, &frame)).await??;
            }
            Ok::<_, io::Error>(())
        };
        let (confirmed, activity) = watch::channel(Instant::now());
        let read = async {
            loop {
                match read_frame(&mut reader).await? {
                    Frame::Ping => {
                        let _ = tx.try_send(Frame::Pong);
                    }
                    Frame::Pong => {
                        confirmed.send_replace(Instant::now());
                    }
                    Frame::Ack(id, ok) => {
                        ack_tx
                            .try_send((id, ok))
                            .map_err(|_| invalid("unexpected ack"))?;
                        confirmed.send_replace(Instant::now());
                    }
                    Frame::Delivery(message) => {
                        let id = message.id.clone();
                        let admitted = valid_message(&message)
                            && match message.label("peer_id") {
                                Some(id) => id == local.id,
                                None => local.accepts(&message.kind),
                            }
                            && inbox
                                .try_send(Incoming::Delivery {
                                    from: peer_id.clone(),
                                    message,
                                    respond: Responder {
                                        id: id.clone(),
                                        writer: tx.clone(),
                                    },
                                })
                                .is_ok();
                        tx.try_send(Frame::Ack(id, admitted))
                            .map_err(|_| invalid("session queue unavailable"))?;
                    }
                    Frame::Reply(message_id, payload) if payload.len() <= PAYLOAD_LIMIT => {
                        inbox
                            .try_send(Incoming::Reply(Reply {
                                peer: peer_id.clone(),
                                message_id,
                                payload,
                            }))
                            .map_err(|_| invalid("reply inbox unavailable"))?;
                    }
                    _ => return Err::<(), _>(invalid("unexpected frame")),
                }
            }
        };
        // The writer must not stop reads: both ends may send at the same time.
        tokio::select! { _ = read => (), _ = write => (), _ = heartbeat(&tx, activity) => (), _ = stop => () }
    });
    Ok((
        remote,
        TcpConnector {
            writer: out,
            acks,
            _stop: stop_tx,
        },
    ))
}

fn valid_text(s: &str) -> bool {
    !s.is_empty() && s.len() <= 256
}
fn valid_peer(p: &Peer) -> bool {
    valid_text(&p.id) && p.types.len() <= 256 && p.types.iter().all(|s| valid_text(s))
}
fn valid_message(m: &Message) -> bool {
    valid_text(&m.id)
        && valid_text(&m.kind)
        && valid_text(&m.etag)
        && m.labels.len() <= 64
        && m.labels
            .iter()
            .all(|(k, v)| valid_text(k) && v.len() <= 256)
        && m.label("peer_id").is_none_or(valid_text)
        && m.payload.len() <= PAYLOAD_LIMIT
}
fn invalid(reason: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, reason)
}

async fn read_frame(r: &mut (impl AsyncRead + Unpin)) -> io::Result<Frame> {
    let len = r.read_u32().await? as usize;
    if len > FRAME_LIMIT {
        return Err(invalid("frame too large"));
    }
    let mut bytes = vec![0; len];
    r.read_exact(&mut bytes).await?;
    Ok(serde_json::from_slice(&bytes)?)
}
async fn write_frame(w: &mut (impl AsyncWrite + Unpin), frame: &Frame) -> io::Result<()> {
    let bytes = serde_json::to_vec(frame)?;
    if bytes.len() > FRAME_LIMIT {
        return Err(invalid("frame too large"));
    }
    w.write_u32(bytes.len() as u32).await?;
    w.write_all(&bytes).await
}
