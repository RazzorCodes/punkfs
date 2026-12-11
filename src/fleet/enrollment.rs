//! Trusted-LAN enrollment through Avahi. Addresses are deliberately ephemeral.
use std::collections::{HashMap, HashSet};
use std::ffi::CString;
use std::io::Read;
use std::net::{IpAddr, SocketAddr};
use std::process::{Command, Stdio};
use std::sync::{
    Arc, Mutex, RwLock,
    atomic::{AtomicBool, Ordering},
};
use std::time::{Duration, Instant};

use zbus::blocking::{Connection, Proxy};
use zbus::zvariant::OwnedObjectPath;

use crate::grpc::peer::AddPeer;
use crate::store::Store;
use crate::telemetry::{self, Event, Severity};

/// Candidate endpoints, separate from the store's usable routes.
pub(crate) type Peers = Arc<RwLock<HashMap<String, String>>>;
pub(crate) type Found = Arc<Mutex<HashSet<String>>>;

pub(crate) const MAX_NODE_ID_BYTES: usize = (255 - "node=".len()) / 2;
const DBUS_TIMEOUT: Duration = Duration::from_secs(1);

fn log(severity: Severity, message: &str, peer: Option<&str>, detail: Option<&str>) {
    if let Some(logger) = telemetry::global() {
        let mut event = Event::new(severity, "fleet.enrollment", message);
        if let Some(peer) = peer {
            event
                .fields
                .insert("peer_id".into(), serde_json::json!(peer));
        }
        if let Some(detail) = detail {
            event
                .fields
                .insert("detail".into(), serde_json::json!(detail));
        }
        logger.emit(event);
    }
}

pub(crate) fn searching(known: &[String]) {
    for id in known {
        log(Severity::Info, "searching for known peer", Some(id), None);
    }
}

pub(crate) fn found(found: &Found, id: &str) {
    if found.lock().unwrap().insert(id.to_owned()) {
        log(Severity::Info, "peer found", Some(id), None);
    }
}

fn hex_id(id: &str) -> String {
    id.as_bytes().iter().map(|b| format!("{b:02x}")).collect()
}
fn decode_id(hex: &str) -> Option<String> {
    if hex.len() % 2 != 0 {
        return None;
    }
    let bytes = hex
        .as_bytes()
        .chunks_exact(2)
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).ok()?, 16).ok())
        .collect::<Option<Vec<_>>>()?;
    String::from_utf8(bytes).ok().filter(|id| !id.is_empty())
}

// avahi-browse's parsable resolved records contain address, port and TXT.
fn parse_record(line: &str, interface: Option<&str>) -> Option<(String, String)> {
    let fields: Vec<_> = line.split(';').collect();
    if fields.len() < 10
        || fields[0] != "="
        || fields[2] != "IPv4"
        || interface.is_some_and(|name| fields[1] != name)
    {
        return None;
    }
    let ip: IpAddr = fields[7].parse().ok()?;
    let port: u16 = fields[8].parse().ok()?;
    if port == 0 {
        return None;
    }
    let txt = fields[9]
        .split('"')
        .find_map(|item| item.strip_prefix("node="))?;
    let id = decode_id(txt)?;
    Some((id, format!("http://{}", SocketAddr::new(ip, port))))
}

fn default_interface() -> Option<String> {
    std::fs::read_to_string("/proc/net/route")
        .ok()?
        .lines()
        .skip(1)
        .find_map(|line| {
            let mut fields = line.split_whitespace();
            let name = fields.next()?;
            let destination = fields.next()?;
            let _gateway = fields.next()?;
            let flags = u32::from_str_radix(fields.next()?, 16).ok()?;
            (destination == "00000000" && flags & 1 != 0).then(|| name.to_owned())
        })
}

fn browse(stop: &AtomicBool, interface: Option<&str>) -> Result<Vec<(String, String)>, String> {
    let mut child = Command::new("avahi-browse")
        .args(["-p", "-r", "-t", "_punkfs._tcp"])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|e| e.to_string())?;
    let mut stdout = child.stdout.take().ok_or("missing browse output")?;
    let reader = std::thread::spawn(move || {
        let mut bytes = Vec::new();
        let _ = stdout.read_to_end(&mut bytes);
        bytes
    });
    let deadline = Instant::now() + Duration::from_secs(5);
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) if !stop.load(Ordering::Relaxed) && Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(50))
            }
            _ => {
                let _ = child.kill();
                let _ = child.wait();
                let _ = reader.join();
                return Err("Avahi browse timed out or stopped".into());
            }
        }
    };
    let bytes = reader.join().map_err(|_| "Avahi output reader failed")?;
    if !status.success() {
        return Err("Avahi browse failed".into());
    }
    Ok(String::from_utf8_lossy(&bytes)
        .lines()
        .filter_map(|line| parse_record(line, interface))
        .collect())
}

/// Drop joins the worker; its D-Bus connection withdraws the advertisement.
pub(crate) struct Discovery {
    stop: Arc<AtomicBool>,
    worker: Option<std::thread::JoinHandle<()>>,
}
impl Discovery {
    pub(crate) fn stop(&self) {
        self.stop.store(true, Ordering::Relaxed);
    }
}
impl Drop for Discovery {
    fn drop(&mut self) {
        self.stop();
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

pub(crate) fn start(
    node_id: String,
    listen: SocketAddr,
    interface: Option<String>,
    timeout: Duration,
    store: Arc<Store>,
    peers: Peers,
    manual: HashMap<String, String>,
    found_ids: Found,
    known: Vec<String>,
    add: AddPeer,
) -> Discovery {
    let stop = Arc::new(AtomicBool::new(false));
    let stopped = stop.clone();
    let worker = std::thread::spawn(move || {
        // Give configured endpoints one bounded attempt before starting mDNS.
        for _ in 0..25 {
            if stopped.load(Ordering::Relaxed) {
                return;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        let started = Instant::now();
        let runtime = match tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
        {
            Ok(runtime) => runtime,
            Err(err) => {
                log(
                    Severity::Error,
                    "discovery runtime unavailable",
                    None,
                    Some(&err.to_string()),
                );
                return;
            }
        };
        let mut reported_missing = false;
        let instance = uuid::Uuid::new_v4();
        let service = format!("punkfs-{instance}");
        let txt = vec![format!("node={}", hex_id(&node_id)).into_bytes()];
        let interface = interface.or_else(default_interface);
        let ifindex = match interface.as_deref() {
            Some(name) => CString::new(name)
                .ok()
                .map(|n| unsafe { libc::if_nametoindex(n.as_ptr()) } as i32)
                .unwrap_or(0),
            None => -1,
        };
        let mut discovered: HashMap<String, String> = HashMap::new();
        while !stopped.load(Ordering::Relaxed) {
            if !reported_missing && started.elapsed() >= timeout {
                let found = found_ids.lock().unwrap();
                for id in &known {
                    if !found.contains(id) {
                        log(Severity::Info, "known peer not found yet", Some(id), None);
                    }
                }
                reported_missing = true;
            }
            let mut run = || -> Result<(), Box<dyn std::error::Error>> {
                if ifindex == 0 {
                    return Err("discovery interface not found".into());
                }
                let conn = runtime.block_on(async {
                    let builder = zbus::connection::Builder::system()?.method_timeout(DBUS_TIMEOUT);
                    let conn = tokio::time::timeout(DBUS_TIMEOUT, builder.build()).await??;
                    Ok::<_, Box<dyn std::error::Error>>(Connection::from(conn))
                })?;
                let server = Proxy::new(
                    &conn,
                    "org.freedesktop.Avahi",
                    "/",
                    "org.freedesktop.Avahi.Server2",
                )?;
                let path: OwnedObjectPath = server.call("EntryGroupNew", &())?;
                let group = Proxy::new(
                    &conn,
                    "org.freedesktop.Avahi",
                    path.as_str(),
                    "org.freedesktop.Avahi.EntryGroup",
                )?;
                let host = if listen.ip().is_unspecified() {
                    String::new()
                } else {
                    let host = format!("{service}.local");
                    group.call::<_, _, ()>(
                        "AddAddress",
                        &(ifindex, 0i32, 16u32, &host, listen.ip().to_string()),
                    )?;
                    host
                };
                group.call::<_, _, ()>(
                    "AddService",
                    &(
                        ifindex,
                        0i32,
                        0u32,
                        &service,
                        "_punkfs._tcp",
                        "local",
                        &host,
                        listen.port(),
                        &txt,
                    ),
                )?;
                group.call::<_, _, ()>("Commit", &())?;
                log(
                    Severity::Info,
                    "Avahi service published",
                    None,
                    interface.as_deref(),
                );
                while !stopped.load(Ordering::Relaxed) {
                    if !reported_missing && started.elapsed() >= timeout {
                        let found = found_ids.lock().unwrap();
                        for id in &known {
                            if !found.contains(id) {
                                log(Severity::Info, "known peer not found yet", Some(id), None);
                            }
                        }
                        reported_missing = true;
                    }
                    let records =
                        browse(&stopped, interface.as_deref()).map_err(std::io::Error::other)?;
                    let mut seen = HashSet::new();
                    for (id, url) in records {
                        if id == node_id || !seen.insert(id.clone()) {
                            continue;
                        }
                        if discovered.get(&id) == Some(&url) {
                            continue;
                        }
                        log(Severity::Info, "peer advertisement found", Some(&id), None);
                        let mut candidates = peers.write().unwrap();
                        if candidates.get(&id) != Some(&url) {
                            candidates.insert(id.clone(), url.clone());
                            let _ = add.send((id.clone(), url.clone(), false));
                        }
                        discovered.insert(id, url);
                    }
                    for id in discovered
                        .keys()
                        .filter(|id| !seen.contains(*id))
                        .cloned()
                        .collect::<Vec<_>>()
                    {
                        let expired = discovered.remove(&id).expect("discovered peer");
                        let mut candidates = peers.write().unwrap();
                        let fallback = manual.get(&id);
                        if candidates.get(&id) != Some(&expired) || fallback == Some(&expired) {
                            continue;
                        }
                        if fallback.is_none_or(|url| !store.has_peer_at(&id, url)) {
                            store.remove_peer(&id);
                        }
                        log(
                            Severity::Info,
                            "peer advertisement withdrawn",
                            Some(&id),
                            None,
                        );
                        if let Some(url) = fallback {
                            candidates.insert(id.clone(), url.clone());
                            let _ = add.send((id, url.clone(), true));
                        } else {
                            candidates.remove(&id);
                        }
                    }
                    let state: i32 = group.call("GetState", &())?;
                    if state != 1 && state != 2 {
                        return Err("Avahi publication lost".into());
                    }
                    for _ in 0..20 {
                        if stopped.load(Ordering::Relaxed) {
                            break;
                        }
                        std::thread::sleep(Duration::from_millis(100));
                    }
                }
                Ok(())
            };
            if let Err(error) = run() {
                log(
                    Severity::Warning,
                    "Avahi discovery unavailable; retrying",
                    None,
                    Some(&error.to_string()),
                );
            }
            for _ in 0..20 {
                if stopped.load(Ordering::Relaxed) {
                    break;
                }
                std::thread::sleep(Duration::from_millis(100));
            }
        }
    });
    Discovery {
        stop,
        worker: Some(worker),
    }
}
