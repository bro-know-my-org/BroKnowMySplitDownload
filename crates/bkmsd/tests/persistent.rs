#[path = "persistent/matrix.rs"]
mod matrix;
#[cfg(target_os = "linux")]
#[path = "persistent/pressure.rs"]
mod pressure;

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
    serve_with_capacity(origin, dir, "8").await
}

async fn serve_with_capacity(origin: &Origin, dir: &Path, mib: &str) -> (Child, String) {
    start_proxy(origin, dir, mib, &[]).await
}

async fn start_proxy(origin: &Origin, dir: &Path, mib: &str, extra: &[&str]) -> (Child, String) {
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
            mib,
            "--listen",
            "127.0.0.1:0",
            "--upstream",
            origin.url.strip_suffix("/object").unwrap(),
        ])
        .args(extra)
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
        range.map(|_| format!("bytes {}-{}/{}", span.start, span.end - 1, expected.len()))
    );
    let mut buf = vec![0; span.len().clamp(1, 65536)];
    for chunk in expected[span].chunks(buf.len()) {
        reader.read_exact(&mut buf[..chunk.len()]).await.unwrap();
        assert!(
            &buf[..chunk.len()] == chunk,
            "response bytes differ from origin"
        );
    }
    assert_eq!(reader.read(&mut buf).await.unwrap(), 0);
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
        let pending = dir.path().join("bkmsd-extents-v1/.pending-crash");
        std::fs::write(&pending, b"partial").unwrap();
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
        assert!(!pending.try_exists().unwrap());
        get(&addr, None, 0..LEN, &content(LEN)).await;
        let sent: usize = origin.records()[before..].iter().map(|r| r.sent).sum();
        assert_eq!(sent, LEN - committed + 1);
        proxy.kill().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn weak_network_retries_are_shared_by_slow_and_normal_readers() {
    timeout(Duration::from_secs(30), async {
        let len = 5 * LEN;
        let origin = Origin::start(len, Fault::WeakNetwork(0x75ab)).await;
        let dir = tempfile::tempdir().unwrap();
        let expected = content(len);
        let (mut proxy, addr) = serve(&origin, dir.path()).await;
        let mut socket = TcpStream::connect(&addr).await.unwrap();
        socket2::SockRef::from(&socket)
            .set_recv_buffer_size(65536)
            .unwrap();
        socket
            .write_all(b"GET /object HTTP/1.1\r\nHost: cache.test\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut reader = BufReader::new(socket);
        let mut line = String::new();
        reader.read_line(&mut line).await.unwrap();
        assert!(line.starts_with("HTTP/1.1 200 "), "{line}");
        while line != "\r\n" {
            line.clear();
            assert_ne!(reader.read_line(&mut line).await.unwrap(), 0);
        }
        let slow = async {
            let mut block = vec![0; 16384];
            for chunk in expected.chunks(block.len()) {
                tokio::time::sleep(Duration::from_millis(3)).await;
                reader.read_exact(&mut block[..chunk.len()]).await.unwrap();
                assert!(block[..chunk.len()] == *chunk);
            }
            assert_eq!(reader.read(&mut block).await.unwrap(), 0);
        };
        tokio::join!(slow, get(&addr, None, 0..len, &expected));

        let records = origin.records();
        let data: Vec<_> = records
            .iter()
            .filter(|r| r.range.as_deref() != Some("bytes=0-0"))
            .collect();
        let sent: usize = data.iter().map(|r| r.sent).sum();
        // At most one replayed segment per interrupted response.
        assert!((len..=len + 2 * 128 * 1024).contains(&sent), "{sent}");
        assert!(data.len() <= len / (128 * 1024) + 2, "{}", data.len());
        for record in &data[..2] {
            assert!((8192..8192 + 65536).contains(&record.sent));
        }
        get(&addr, None, 0..len, &expected).await;
        let after = origin.records();
        assert_eq!(after.len(), records.len() + 1);
        assert_eq!(after.last().unwrap().range.as_deref(), Some("bytes=0-0"));
        proxy.kill().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn oversized_scan_preserves_unaligned_tail_across_restart() {
    timeout(Duration::from_secs(20), async {
        let len = 2 * LEN + 73;
        let origin = Origin::start(len, Fault::None).await;
        let dir = tempfile::tempdir().unwrap();
        let expected = content(len);
        let (mut proxy, addr) = serve_with_capacity(&origin, dir.path(), "1").await;
        get(&addr, None, 0..len, &expected).await;
        assert_fetches(&origin, 1, 0..len);
        proxy.kill().await.unwrap();
        origin.take_records();
        let (mut proxy, addr) = serve_with_capacity(&origin, dir.path(), "1").await;
        get(&addr, None, 0..len, &expected).await;
        assert_fetches(&origin, 1, 0..len - LEN);
        origin.take_records();
        let range = "41-130";
        for _ in 0..2 {
            get(&addr, Some(range), 41..131, &expected).await;
        }
        assert_fetches(&origin, 2, 41..131);
        proxy.kill().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn older_warm_tail_survives_newer_prefix_eviction() {
    timeout(Duration::from_secs(15), async {
        let len = 2 * LEN;
        let origin = Origin::start(len, Fault::None).await;
        let dir = tempfile::tempdir().unwrap();
        let expected = content(len);
        let (mut proxy, addr) = serve_with_capacity(&origin, dir.path(), "1").await;
        for start in [LEN, 0] {
            let end = start + LEN / 2;
            let range = format!("{start}-{}", end - 1);
            get(&addr, Some(&range), start..end, &expected).await;
        }
        get(&addr, None, 0..len, &expected).await;
        assert_fetches(&origin, 3, 0..len);
        proxy.kill().await.unwrap();
        origin.take_records();
        let (mut proxy, addr) = serve_with_capacity(&origin, dir.path(), "1").await;
        get(&addr, None, 0..len, &expected).await;
        assert_fetches(&origin, 1, 0..LEN);
        proxy.kill().await.unwrap();
    })
    .await
    .unwrap();
}
