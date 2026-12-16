#[path = "../../bkmsd-core/tests/support/mod.rs"]
mod support;

use std::{ops::Range, path::Path, process::Stdio, time::Duration};
use support::{Fault, Origin, content};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpStream,
    process::{Child, Command},
    time::timeout,
};

const LEN: usize = 1024 * 1024;

async fn serve(origin: &Origin, dir: &Path) -> (Child, String) {
    let mut child = Command::new(env!("CARGO_BIN_EXE_bkmsd"))
        .kill_on_drop(true)
        .args([
            "--threshold",
            "1",
            "--segment-size",
            "128KiB",
            "serve",
            "--cache-dir",
        ])
        .arg(dir)
        .args([
            "--cache-mib",
            "8",
            "--listen",
            "127.0.0.1:0",
            "--upstream",
            origin.url.strip_suffix("/object").unwrap(),
        ])
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut line = String::new();
    BufReader::new(child.stderr.as_mut().unwrap())
        .read_line(&mut line)
        .await
        .unwrap();
    let addr = line
        .trim_end()
        .strip_prefix("Listening on http://")
        .unwrap();
    (child, addr.to_owned())
}

async fn get(addr: &str, range: Option<&str>, span: Range<usize>, expected: &[u8]) {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let header = range.map_or_else(String::new, |r| format!("Range: bytes={r}\r\n"));
    let wire =
        format!("GET /object HTTP/1.1\r\nHost: cache.test\r\n{header}Connection: close\r\n\r\n");
    stream.write_all(wire.as_bytes()).await.unwrap();
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    reader.read_line(&mut line).await.unwrap();
    let status = if range.is_some() { 206 } else { 200 };
    assert!(line.starts_with(&format!("HTTP/1.1 {status} ")), "{line}");
    let mut content_range = None;
    loop {
        line.clear();
        assert_ne!(reader.read_line(&mut line).await.unwrap(), 0);
        if line == "\r\n" {
            break;
        }
        let (name, value) = line.split_once(':').unwrap();
        if name.eq_ignore_ascii_case("content-range") {
            assert!(content_range.replace(value.trim().to_owned()).is_none());
        }
    }
    assert_eq!(
        content_range,
        range.map(|_| format!("bytes {}-{}/{LEN}", span.start, span.end - 1))
    );
    let mut body = Vec::new();
    reader.read_to_end(&mut body).await.unwrap();
    assert_eq!(body.len(), span.len());
    assert!(body == expected[span], "response bytes differ from origin");
}

fn assert_fetches(origin: &Origin, gets: usize, union: Range<usize>) {
    let mut probes = 0;
    let mut intervals = Vec::new();
    for record in origin.records() {
        let range = record.range.unwrap();
        if range == "bytes=0-0" {
            probes += 1;
            continue;
        }
        let (start, end) = range
            .strip_prefix("bytes=")
            .unwrap()
            .split_once('-')
            .unwrap();
        let start = start.parse::<usize>().unwrap();
        let end = end.parse::<usize>().unwrap() + 1;
        assert!(start < end);
        assert_eq!(record.sent, end - start);
        intervals.push((start, end));
    }
    assert_eq!(probes, gets);
    intervals.sort_unstable();
    let mut cursor = union.start;
    for (start, end) in intervals {
        assert_eq!(start, cursor, "gap or duplicate upstream bytes");
        cursor = end;
    }
    assert_eq!(cursor, union.end);
}

#[tokio::test]
async fn overlapping_ranges_survive_restart_and_full_get_warms_suffix() {
    timeout(Duration::from_secs(30), async {
        let origin = Origin::start(LEN, Fault::DelayedEnd(Duration::from_millis(45))).await;
        let dir = tempfile::tempdir().unwrap();
        let expected = content(LEN);
        let (mut proxy, addr) = serve(&origin, dir.path()).await;
        tokio::join!(
            get(&addr, Some("12345-524287"), 12345..524288, &expected),
            get(&addr, Some("262144-800000"), 262144..800001, &expected),
        );
        assert_fetches(&origin, 2, 12345..800001);
        proxy.kill().await.unwrap();

        let (mut proxy, addr) = serve(&origin, dir.path()).await;
        get(&addr, None, 0..LEN, &expected).await;
        assert_fetches(&origin, 3, 0..LEN);
        get(&addr, Some("-8193"), LEN - 8193..LEN, &expected).await;
        assert_fetches(&origin, 4, 0..LEN);
        proxy.kill().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn killed_writer_keeps_only_committed_extents() {
    timeout(Duration::from_secs(20), async {
        let origin = Origin::limited(LEN, support::Rate::Aggregate(LEN)).await;
        let dir = tempfile::tempdir().unwrap();
        let (mut proxy, addr) = serve(&origin, dir.path()).await;
        let mut socket = TcpStream::connect(addr).await.unwrap();
        socket
            .write_all(b"GET /object HTTP/1.1\r\nHost: cache.test\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        socket.read_exact(&mut [0; 4096]).await.unwrap();
        proxy.kill().await.unwrap();
        let committed: usize = dir
            .path()
            .join("bkmsd-extents-v1")
            .read_dir()
            .unwrap()
            .map(|e| e.unwrap())
            .filter(|e| !e.file_name().to_string_lossy().starts_with('.'))
            .map(|e| e.metadata().unwrap().len() as usize)
            .sum();
        assert!((1..LEN).contains(&committed));
        let before = origin.records().len();
        let (mut proxy, addr) = serve(&origin, dir.path()).await;
        get(&addr, None, 0..LEN, &content(LEN)).await;
        let sent: usize = origin.records()[before..].iter().map(|r| r.sent).sum();
        assert_eq!(sent, LEN - committed + 1);
        proxy.kill().await.unwrap();
    })
    .await
    .unwrap();
}
