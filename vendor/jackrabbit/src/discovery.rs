//! Typed Avahi discovery for Jackrabbit meshes. No application configuration parsing or catalog access.
use std::{
    collections::{HashMap, HashSet},
    ffi::CString,
    io::Read,
    net::{IpAddr, SocketAddr},
    process::{Command, Stdio},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

use zbus::blocking::{Connection, Proxy};
use zbus::zvariant::OwnedObjectPath;

use super::mesh::Endpoint;

const DBUS_TIMEOUT: Duration = Duration::from_secs(1);

/// Typed Avahi settings. Applications should construct this from their own configuration.
#[derive(Clone, Debug)]
pub struct AvahiSettings {
    pub service_type: String,
    pub interface: Option<String>,
    pub report_after: Duration,
}

impl AvahiSettings {
    pub fn new(service_type: &str, interface: Option<String>, report_after: Duration) -> Self {
        Self {
            service_type: service_type.into(),
            interface,
            report_after,
        }
    }
}

/// A discovery result; withdrawal carries the exact endpoint that was advertised.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DiscoveryEvent {
    Found { peer_id: String, endpoint: Endpoint },
    Withdrawn { peer_id: String, endpoint: Endpoint },
    Unavailable { detail: String },
    KnownPeerNotFoundYet { peer_id: String },
}

/// The advertisement/discovery worker. Dropping it stops and joins the worker.
pub struct Discovery {
    stop: Arc<AtomicBool>,
    worker: Option<thread::JoinHandle<()>>,
}

impl Discovery {
    /// Publish one PunkFS-compatible Avahi service and discover IPv4 peers.
    /// The wire service name and TXT encoding intentionally preserve the existing protocol.
    pub fn start(
        node_id: String,
        listen: SocketAddr,
        settings: AvahiSettings,
        known_peers: Vec<String>,
        callback: Arc<dyn Fn(DiscoveryEvent) + Send + Sync>,
    ) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let worker_stop = stop.clone();
        let worker = thread::spawn(move || {
            let started = Instant::now();
            let mut missing_reported = false;
            let runtime = match tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build()
            {
                Ok(runtime) => runtime,
                Err(error) => {
                    callback(DiscoveryEvent::Unavailable {
                        detail: error.to_string(),
                    });
                    return;
                }
            };
            let instance = uuid::Uuid::new_v4();
            let service = format!("jr-{instance}");
            let txt = vec![format!("node={}", hex_id(&node_id)).into_bytes()];
            let interface = settings.interface.or_else(default_interface);
            let ifindex = match interface.as_deref() {
                Some(name) => CString::new(name)
                    .ok()
                    .map(|name| unsafe { libc::if_nametoindex(name.as_ptr()) } as i32)
                    .unwrap_or(0),
                None => -1,
            };
            let mut discovered = HashMap::<String, Endpoint>::new();

            while !worker_stop.load(Ordering::Relaxed) {
                if !missing_reported && started.elapsed() >= settings.report_after {
                    for peer_id in &known_peers {
                        if !discovered.contains_key(peer_id) {
                            callback(DiscoveryEvent::KnownPeerNotFoundYet {
                                peer_id: peer_id.clone(),
                            });
                        }
                    }
                    missing_reported = true;
                }
                let mut run = || -> Result<(), Box<dyn std::error::Error>> {
                    if ifindex == 0 {
                        return Err("discovery interface not found".into());
                    }
                    let conn = runtime.block_on(async {
                        let builder =
                            zbus::connection::Builder::system()?.method_timeout(DBUS_TIMEOUT);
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
                            settings.service_type.as_str(),
                            "local",
                            &host,
                            listen.port(),
                            &txt,
                        ),
                    )?;
                    group.call::<_, _, ()>("Commit", &())?;

                    while !worker_stop.load(Ordering::Relaxed) {
                        if !missing_reported && started.elapsed() >= settings.report_after {
                            for peer_id in &known_peers {
                                if !discovered.contains_key(peer_id) {
                                    callback(DiscoveryEvent::KnownPeerNotFoundYet {
                                        peer_id: peer_id.clone(),
                                    });
                                }
                            }
                            missing_reported = true;
                        }
                        let records =
                            browse(&worker_stop, interface.as_deref(), &settings.service_type)?;
                        let mut seen = HashSet::new();
                        for (peer_id, endpoint) in records {
                            if peer_id == node_id || !seen.insert(peer_id.clone()) {
                                continue;
                            }
                            if discovered.get(&peer_id) == Some(&endpoint) {
                                continue;
                            }
                            discovered.insert(peer_id.clone(), endpoint.clone());
                            callback(DiscoveryEvent::Found { peer_id, endpoint });
                        }
                        let vanished: Vec<_> = discovered
                            .keys()
                            .filter(|id| !seen.contains(*id))
                            .cloned()
                            .collect();
                        for peer_id in vanished {
                            if let Some(endpoint) = discovered.remove(&peer_id) {
                                callback(DiscoveryEvent::Withdrawn { peer_id, endpoint });
                            }
                        }
                        let state: i32 = group.call("GetState", &())?;
                        if state != 1 && state != 2 {
                            return Err("Avahi publication lost".into());
                        }
                        sleep_interruptible(&worker_stop, Duration::from_secs(2));
                    }
                    Ok(())
                };
                if let Err(error) = run() {
                    if !worker_stop.load(Ordering::Relaxed) {
                        callback(DiscoveryEvent::Unavailable {
                            detail: error.to_string(),
                        });
                    }
                }
                sleep_interruptible(&worker_stop, Duration::from_secs(2));
            }
        });
        Self {
            stop,
            worker: Some(worker),
        }
    }

    pub fn stop(&self) {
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

fn sleep_interruptible(stop: &AtomicBool, duration: Duration) {
    let end = Instant::now() + duration;
    while !stop.load(Ordering::Relaxed) && Instant::now() < end {
        thread::sleep(Duration::from_millis(100));
    }
}

fn hex_id(id: &str) -> String {
    id.as_bytes()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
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

fn parse_record(line: &str, interface: Option<&str>) -> Option<(String, Endpoint)> {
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
    Some((id, Endpoint::new(ip.to_string(), port)))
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

fn browse(
    stop: &AtomicBool,
    interface: Option<&str>,
    service_type: &str,
) -> Result<Vec<(String, Endpoint)>, String> {
    let mut child = Command::new("avahi-browse")
        .args(["-p", "-r", "-t", service_type])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|e| e.to_string())?;
    let mut stdout = child.stdout.take().ok_or("missing browse output")?;
    let reader = thread::spawn(move || {
        let mut bytes = Vec::new();
        let _ = stdout.read_to_end(&mut bytes);
        bytes
    });
    let deadline = Instant::now() + Duration::from_secs(5);
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) if !stop.load(Ordering::Relaxed) && Instant::now() < deadline => {
                thread::sleep(Duration::from_millis(50))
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_existing_avahi_txt_and_endpoint_format() {
        let record = "=;lo;IPv4;punkfs-test;_punkfs._tcp;local;host.local;127.0.0.1;7000;\"node=6e6f64652d61\"";
        assert_eq!(
            parse_record(record, Some("lo")),
            Some(("node-a".into(), Endpoint::new("127.0.0.1", 7000)))
        );
        assert!(parse_record(record, Some("eth0")).is_none());
    }

    #[test]
    fn id_encoding_is_byte_stable() {
        for id in ["node-a", "nœud"] {
            assert_eq!(decode_id(&hex_id(id)), Some(id.into()));
        }
    }
}
