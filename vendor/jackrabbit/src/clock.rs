use std::{
    fs::{self, File},
    io::{self, Write},
    path::Path,
    sync::atomic::{AtomicU64, Ordering},
    time::{SystemTime, UNIX_EPOCH},
};

/// Compare lexicographically, only for messages from the same stable peer ID.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(
    feature = "jackrabbit-tcp",
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct Timestamp {
    pub incarnation: u64,
    pub unix_micros: u64,
}

/// One clock per publishing peer. Only startup touches disk, never a handoff.
pub struct PeerClock {
    incarnation: u64,
    last: AtomicU64,
    _lock: Option<File>,
}

impl PeerClock {
    /// Use the same durable directory whenever this peer ID is restarted.
    /// An exclusive lock prevents two live incarnations using the same state.
    pub fn open(dir: &Path) -> io::Result<Self> {
        fs::create_dir_all(dir)?;
        let lock = File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(dir.join("clock.lock"))?;
        lock.try_lock()?;
        let path = dir.join("clock.epoch");
        let previous = match fs::read_to_string(&path) {
            Ok(text) => text.trim().parse::<u64>().map_err(io::Error::other)?,
            Err(e) if e.kind() == io::ErrorKind::NotFound => 0,
            Err(e) => return Err(e),
        };
        let incarnation = previous
            .checked_add(1)
            .ok_or_else(|| io::Error::other("peer clock exhausted"))?;
        let tmp = dir.join("clock.epoch.tmp");
        let mut file = File::create(&tmp)?;
        writeln!(file, "{incarnation}")?;
        file.sync_all()?;
        fs::rename(tmp, path)?;
        File::open(dir)?.sync_all()?;
        Ok(Self {
            incarnation,
            last: AtomicU64::new(0),
            _lock: Some(lock),
        })
    }

    /// Process-local compatibility clock. Not restart-stable; do not mix clock modes for a peer ID.
    pub(crate) const fn volatile() -> Self {
        Self {
            incarnation: 0,
            last: AtomicU64::new(0),
            _lock: None,
        }
    }

    pub fn now(&self) -> Timestamp {
        let wall = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_micros() as u64;
        let previous = self
            .last
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |last| {
                last.checked_add(1).map(|next| next.max(wall))
            })
            .expect("peer timestamp exhausted");
        Timestamp {
            incarnation: self.incarnation,
            unix_micros: (previous + 1).max(wall),
        }
    }
}
