//! Partition only the JR connection. Keep HTTP/2 working and count real request
//! headers, so a quick response from the owner cannot mask an unwanted RPC.
use super::{Node, addresses, require_fuse};
use std::{
    fs, io,
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
    },
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

#[derive(Default)]
struct Link {
    partition: AtomicBool,
    requests: AtomicUsize,
}
async fn control(
    mut r: impl AsyncRead + Unpin,
    mut w: impl AsyncWrite + Unpin,
    link: &Link,
) -> io::Result<()> {
    let mut buf = [0; 4096];
    loop {
        let n = r.read(&mut buf).await?;
        if n == 0 {
            return Ok(());
        }
        if !link.partition.load(SeqCst) {
            w.write_all(&buf[..n]).await?;
        }
    }
}
async fn requests(
    mut r: impl AsyncRead + Unpin,
    mut w: impl AsyncWrite + Unpin,
    link: &Link,
) -> io::Result<()> {
    let mut preface = [0; 24];
    r.read_exact(&mut preface).await?;
    w.write_all(&preface).await?;
    loop {
        let mut header = [0; 9];
        r.read_exact(&mut header).await?;
        let n = u32::from_be_bytes([0, header[0], header[1], header[2]]);
        if header[3] == 1 {
            link.requests.fetch_add(1, SeqCst);
        }
        w.write_all(&header).await?;
        tokio::io::copy(&mut (&mut r).take(n.into()), &mut w).await?;
    }
}
async fn proxy(listener: TcpListener, owner: SocketAddr, link: Arc<Link>) {
    while let Ok((client, _)) = listener.accept().await {
        let link = link.clone();
        tokio::spawn(async move {
            let mut first = [0];
            if client.peek(&mut first).await.unwrap_or(0) == 0 {
                return;
            }
            let Ok(server) = TcpStream::connect(owner).await else {
                return;
            };
            let (cr, mut cw) = client.into_split();
            let (mut sr, sw) = server.into_split();
            if first[0] == b'P' {
                tokio::select! {_=requests(cr,sw,&link)=>(),_=tokio::io::copy(&mut sr,&mut cw)=>()}
            } else {
                tokio::select! {_=control(cr,sw,&link)=>(),_=control(sr,cw,&link)=>()}
            }
        });
    }
}
fn until(budget: Duration, mut check: impl FnMut() -> bool) {
    let end = Instant::now() + budget;
    while !check() {
        assert!(Instant::now() < end, "condition not met in {budget:?}");
        std::thread::sleep(Duration::from_millis(30));
    }
}
#[test]
fn silent_link_stops_metadata_rpc_and_reenrollment_resumes_it() {
    if !require_fuse() {
        return;
    }
    let addr = addresses(3);
    let root = tempfile::tempdir().unwrap();
    fs::write(root.path().join("cached"), b"from owner").unwrap();
    // Keep a descriptor to the backing so we can add an unseen name during the partition.
    use std::os::fd::AsRawFd;
    let raw = fs::File::open(root.path()).unwrap();
    let _owner = Node::start("owner", root, addr[0], &[]);
    let rt = tokio::runtime::Runtime::new().unwrap();
    let link = Arc::new(Link::default());
    let listener = rt.block_on(TcpListener::bind(addr[2])).unwrap();
    rt.spawn(proxy(listener, addr[0], link.clone()));
    let reader = Node::start(
        "reader",
        tempfile::tempdir().unwrap(),
        addr[1],
        &[("owner".into(), addr[2])],
    );
    let sees = |name: &str| {
        fs::read_dir(reader.path())
            .unwrap()
            .any(|e| e.unwrap().file_name() == name)
    };
    until(Duration::from_secs(6), || sees("cached"));
    assert!(link.requests.load(SeqCst) > 0);
    link.partition.store(true, SeqCst);
    until(Duration::from_secs(7), || {
        fs::read_to_string(reader._logs.path().join("node.jsonl"))
            .unwrap_or_default()
            .contains("peer unreachable")
    });
    fs::write(format!("/proc/self/fd/{}/new", raw.as_raw_fd()), b"new").unwrap();
    let before = link.requests.load(SeqCst);
    for _ in 0..100 {
        assert!(sees("cached"));
    }
    assert!(!sees("new"));
    assert!(fs::read(reader.path().join("cached")).is_err());
    let start = Instant::now();
    assert_eq!(
        fs::File::create_new(reader.path().join("refused"))
            .unwrap_err()
            .raw_os_error(),
        Some(libc::ETIMEDOUT)
    );
    assert!(start.elapsed() < Duration::from_secs(2));
    assert_eq!(
        link.requests.load(SeqCst),
        before,
        "a foreground operation contacted the offline owner"
    );
    link.partition.store(false, SeqCst);
    until(Duration::from_secs(10), || sees("new"));
    assert!(link.requests.load(SeqCst) > before);
}
