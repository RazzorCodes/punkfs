//! Observe OS resources of the real processes, not a simulated connector.
use super::{Node, addresses, require_fuse};
use std::{
    collections::HashSet,
    fs, io,
    os::unix::fs::{FileExt, MetadataExt},
    path::Path,
    sync::Barrier,
    thread,
    time::{Duration, Instant},
};

fn until(label: &str, mut ok: impl FnMut() -> bool) {
    let end = Instant::now() + Duration::from_secs(8);
    while !ok() {
        assert!(Instant::now() < end, "timed out: {label}");
        thread::sleep(Duration::from_millis(25));
    }
}
fn open(path: &Path) -> fs::File {
    fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .unwrap()
}
fn peer_sockets(node: &Node, ports: &[u16]) -> io::Result<usize> {
    let mut owned = HashSet::new();
    for fd in fs::read_dir(format!("/proc/{}/fd", node.child.id()))? {
        if let Ok(p) = fs::read_link(fd?.path())
            && let Some(id) = p
                .to_str()
                .and_then(|p| p.strip_prefix("socket:["))
                .and_then(|p| p.strip_suffix(']'))
        {
            owned.insert(id.to_owned());
        }
    }
    let mut count = 0;
    for table in ["tcp", "tcp6"] {
        let text = fs::read_to_string(format!("/proc/{}/net/{table}", node.child.id()))?;
        for row in text.lines().skip(1) {
            let f: Vec<_> = row.split_whitespace().collect();
            if f.len() > 9
                && f[3] == "01"
                && owned.contains(f[9])
                && f[1..=2].iter().any(|addr| {
                    addr.rsplit_once(':')
                        .and_then(|(_, s)| u16::from_str_radix(s, 16).ok())
                        .is_some_and(|p| ports.contains(&p))
                })
            {
                count += 1;
            }
        }
    }
    Ok(count)
}
fn holds(node: &Node, identity: (u64, u64)) -> bool {
    fs::read_dir(format!("/proc/{}/fd", node.child.id()))
        .unwrap()
        .flatten()
        .any(|fd| fs::metadata(fd.path()).is_ok_and(|m| (m.dev(), m.ino()) == identity))
}

#[test]
fn opposite_opens_share_one_tcp_connection_and_peer_death_reclaims_owner_fd() {
    if !require_fuse() {
        return;
    }
    let addr = addresses(2);
    let roots = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
    let [ra, rb] = roots;
    fs::write(ra.path().join("owned-a"), b"A").unwrap();
    fs::write(rb.path().join("owned-b"), b"B").unwrap();
    let m = fs::metadata(ra.path().join("owned-a")).unwrap();
    let identity = (m.dev(), m.ino());
    let a = Node::start("a", ra, addr[0], &[("b".into(), addr[1])]);
    let mut b = Node::start("b", rb, addr[1], &[("a".into(), addr[0])]);
    // Warm both unary metadata channels and control enrollment, but no opens.
    let pa = a.path().join("owned-b");
    let pb = b.path().join("owned-a");
    until("both remote owners listed", || {
        fs::metadata(&pa).is_ok() && fs::metadata(&pb).is_ok()
    });
    let ports = [addr[0].port(), addr[1].port()];
    let baseline = peer_sockets(&a, &ports).unwrap();
    assert!(!holds(&a, identity));
    let gate = Barrier::new(2);
    let (ab, ba) = thread::scope(|s| {
        let x = s.spawn(|| {
            gate.wait();
            open(&pa)
        });
        gate.wait();
        let y = open(&pb);
        (x.join().unwrap(), y)
    });
    until("one additional pair socket", || {
        peer_sockets(&a, &ports).unwrap() == baseline + 1
    });
    ab.write_at(b"X", 0).unwrap();
    ab.sync_all().unwrap();
    ba.write_at(b"Y", 0).unwrap();
    ba.sync_all().unwrap();
    let mut data = [0];
    assert_eq!(ab.read_at(&mut data, 0).unwrap(), 1);
    assert_eq!(&data, b"X");
    drop(ab);
    assert_eq!(ba.read_at(&mut data, 0).unwrap(), 1);
    assert_eq!(&data, b"Y");
    assert!(holds(&a, identity), "owner never held the remote open");
    b.stop(); // Kill the opener while ba is STILL open. No Release RPC is possible.
    until(
        "lost work generation reclaimed file on surviving owner",
        || !holds(&a, identity),
    );
    drop(ba);
}
