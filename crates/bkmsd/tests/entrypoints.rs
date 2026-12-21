#[path = "../../bkmsd-core/tests/support/mod.rs"]
mod support;

use sha2::{Digest, Sha256};
use std::{process::Stdio, time::Duration};
use support::{Fault, Origin, content};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    process::Command,
    time::timeout,
};

const LEN: usize = 512 * 1024;
const LIMIT: Duration = Duration::from_secs(15);

fn cli() -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_bkmsd"));
    cmd.kill_on_drop(true)
        .args(["--threshold", "1", "--segment-size", "128KiB"]);
    cmd
}

fn assert_one_fetch(origin: &Origin) {
    let records = origin.records();
    let mut ranges: Vec<_> = records
        .iter()
        .map(|r| r.range.as_deref().unwrap())
        .collect();
    ranges.sort_unstable();
    assert_eq!(
        ranges,
        [
            "bytes=0-0",
            "bytes=0-131071",
            "bytes=131072-262143",
            "bytes=262144-393215",
            "bytes=393216-524287",
        ]
    );
    assert_eq!(records.iter().map(|r| r.sent).sum::<usize>(), LEN + 1);
}

async fn request(addr: &str, wire: &str) -> BufReader<TcpStream> {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream.write_all(wire.as_bytes()).await.unwrap();
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    reader.read_line(&mut line).await.unwrap();
    assert!(line.starts_with("HTTP/1.1 200 "), "{line}");
    loop {
        line.clear();
        assert_ne!(reader.read_line(&mut line).await.unwrap(), 0);
        if line == "\r\n" {
            return reader;
        }
    }
}

#[tokio::test]
async fn forward_accelerates_absolute_http_and_tunnels_early_bytes() {
    timeout(LIMIT, async {
        let origin = Origin::start(LEN, Fault::None).await;
        let mut proxy = cli()
            .args(["forward", "--tunnel-only", "--listen", "127.0.0.1:0"])
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut lines = BufReader::new(proxy.stderr.take().unwrap()).lines();
        let line = lines.next_line().await.unwrap().unwrap();
        let addr = line.strip_prefix("Listening on http://").unwrap();
        let url = &origin.url;
        let uri = url.parse::<http::Uri>().unwrap();
        let host = uri.authority().unwrap();
        let get = format!("GET {url} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n");
        let mut body = Vec::new();
        request(addr, &get)
            .await
            .read_to_end(&mut body)
            .await
            .unwrap();
        assert_eq!(Sha256::digest(body), Sha256::digest(content(LEN)));
        assert_one_fetch(&origin);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let dest = listener.local_addr().unwrap();
        let connect = format!("CONNECT {dest} HTTP/1.1\r\nHost: {dest}\r\n\r\nearly");
        let mut tunnel = request(addr, &connect).await;
        let (mut peer, _) = listener.accept().await.unwrap();
        let mut buf = [0; 5];
        peer.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"early");
        peer.write_all(b"\x00\xffack").await.unwrap();
        tunnel.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"\x00\xffack");
        proxy.kill().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn forward_rejects_wildcard_bind() {
    let mut cmd = cli();
    cmd.env("BKMSD_LANG", "en")
        .args(["forward", "--tunnel-only", "--listen", "0.0.0.0:0"]);
    let result = timeout(LIMIT, cmd.output()).await.unwrap().unwrap();
    assert_eq!(result.status.code(), Some(1));
    assert!(result.stdout.is_empty());
    assert!(String::from_utf8_lossy(&result.stderr).contains("proxy requires a loopback address"));
}

#[tokio::test]
async fn concurrent_downloads_share_cache_and_require_digest() {
    timeout(LIMIT, async {
        let origin = Origin::start(LEN, Fault::DelayedEnd(Duration::from_millis(150))).await;
        let dir = tempfile::tempdir().unwrap();
        let hash = format!("{:x}", Sha256::digest(content(LEN)));
        let download = |path: &str| {
            let mut cmd = cli();
            cmd.current_dir(dir.path()).args([
                "download",
                &origin.url,
                "--cache-dir",
                "cache",
                "-o",
                path,
            ]);
            cmd
        };
        let missing = download("missing").output().await.unwrap();
        assert_eq!(missing.status.code(), Some(2));
        assert!(String::from_utf8_lossy(&missing.stderr).contains("sha256"));
        assert!(origin.records().is_empty());

        let fetch = async |path: &str| {
            let result = download(path)
                .args(["--sha256", &hash])
                .output()
                .await
                .unwrap();
            assert!(
                result.status.success(),
                "{}",
                String::from_utf8_lossy(&result.stderr)
            );
            let bytes = std::fs::read(dir.path().join(path)).unwrap();
            assert_eq!(format!("{:x}", Sha256::digest(bytes)), hash);
        };
        tokio::join!(fetch("first"), fetch("second"));
        assert_one_fetch(&origin);
        fetch("warm").await;
        assert_one_fetch(&origin);
    })
    .await
    .unwrap();
}
