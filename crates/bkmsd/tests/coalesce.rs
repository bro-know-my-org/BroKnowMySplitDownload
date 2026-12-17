#[path = "../../bkmsd-core/tests/support/mod.rs"]
mod support;

use socket2::SockRef;
use std::{process::Stdio, time::Duration};
use support::{Fault, Origin, content};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpStream,
    process::Command,
    time::timeout,
};

const SEGMENT: usize = 128 * 1024;
const LEN: usize = 8 * 1024 * 1024;

async fn get(addr: &str) -> BufReader<TcpStream> {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    SockRef::from(&stream)
        .set_recv_buffer_size(64 * 1024)
        .unwrap();
    let wire = format!("GET /object HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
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

async fn check_body(mut reader: BufReader<TcpStream>, expected: &[u8]) {
    let mut body = Vec::new();
    reader.read_to_end(&mut body).await.unwrap();
    assert_eq!(body.len(), expected.len());
    assert!(body == expected, "response bytes differ from origin");
}

fn assert_fetches(origin: &Origin, count: usize) {
    let records = origin.records();
    let mut actual: Vec<_> = records.iter().map(|r| r.range.clone().unwrap()).collect();
    let mut expected = Vec::new();
    for _ in 0..count {
        expected.push("bytes=0-0".to_owned());
        for start in (0..LEN).step_by(SEGMENT) {
            expected.push(format!("bytes={start}-{}", start + SEGMENT - 1));
        }
    }
    actual.sort_unstable();
    expected.sort_unstable();
    assert_eq!(actual, expected);
    assert_eq!(
        records.iter().map(|r| r.sent).sum::<usize>(),
        count * (LEN + 1)
    );
}

enum Case {
    Pause,
    Disconnect,
    DropAll,
    OverBudget,
    DelayedEnd,
}

async fn overlapping_gets(case: Case) {
    let origin = Origin::start(LEN, Fault::DelayedEnd(Duration::from_millis(60))).await;
    let dir = tempfile::tempdir().unwrap();
    let expected = content(LEN);
    let mut proxy = Command::new(env!("CARGO_BIN_EXE_bkmsd"))
        .kill_on_drop(true)
        .args([
            "--threshold",
            "1",
            "--segment-size",
            "128KiB",
            "serve",
            "-c",
            "4",
            "--listen",
            "127.0.0.1:0",
            "--upstream",
            origin.url.strip_suffix("/object").unwrap(),
            "--coalesce-dir",
        ])
        .arg(dir.path())
        .args([
            "--stats-secs",
            "1",
            "--coalesce-mib",
            if matches!(case, Case::OverBudget) {
                "1"
            } else {
                "8"
            },
        ])
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(proxy.stderr.take().unwrap()).lines();
    let line = lines.next_line().await.unwrap().unwrap();
    let addr = line.strip_prefix("Listening on http://").unwrap();

    let (paused, survivor) = if matches!(case, Case::DelayedEnd) {
        // Join after headers and the first flushed prefix, not during the probe.
        let paused = get(addr).await;
        (paused, get(addr).await)
    } else {
        tokio::join!(get(addr), get(addr))
    };
    if matches!(case, Case::DropAll) {
        let at_drop = origin.records().len();
        drop((paused, survivor));
        wait_empty(dir.path()).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        let settled = origin.records();
        // Allow one window already dispatched before the disconnect.
        assert!(settled.len() <= at_drop + 4);
        tokio::time::sleep(Duration::from_millis(200)).await;
        let records = origin.records();
        assert_eq!(records.len(), settled.len());
        assert!(records.iter().zip(&settled).all(|(a, b)| a.sent == b.sent));
        let ranges: std::collections::HashSet<_> = records
            .iter()
            .filter_map(|r| r.range.as_deref())
            .filter(|r| *r != "bytes=0-0")
            .collect();
        assert!(ranges.len() < LEN / SEGMENT);
        assert!(records.iter().map(|r| r.sent).sum::<usize>() < LEN);
        assert_eq!(
            records
                .iter()
                .filter(|r| r.range.as_deref() == Some("bytes=0-0"))
                .count(),
            1
        );
        proxy.kill().await.unwrap();
        return;
    }
    if matches!(case, Case::Disconnect) {
        drop(paused);
        check_body(survivor, &expected).await;
    } else {
        // Leave one socket unread until its peer has received the entire object.
        check_body(survivor, &expected).await;
        if matches!(case, Case::Pause) {
            assert_fetches(&origin, 1);
            check_body(get(addr).await, &expected).await;
            assert_fetches(&origin, 2);
        }
        check_body(paused, &expected).await;
    }
    wait_empty(dir.path()).await;
    let count = if matches!(case, Case::OverBudget) {
        2
    } else {
        1
    };
    if !matches!(case, Case::Pause) {
        assert_fetches(&origin, count);
        check_body(get(addr).await, &expected).await;
    }
    assert_fetches(&origin, count + 1);
    if matches!(case, Case::Pause | Case::OverBudget) {
        loop {
            let line = lines.next_line().await.unwrap().unwrap();
            let snapshot: serde_json::Value = serde_json::from_str(&line).unwrap();
            let upstream = snapshot["upstream_bytes"].as_u64().unwrap() as usize;
            let shared = snapshot["shared_bytes"].as_u64().unwrap() as usize;
            let expected = ((count + 1) * (LEN + 1), if count == 1 { LEN } else { 0 });
            assert!(upstream <= expected.0 && shared <= expected.1);
            if (upstream, shared) == expected {
                break;
            }
        }
    }
    proxy.kill().await.unwrap();
}

#[tokio::test]
async fn paused_reader_shares_in_flight_fetch_only() {
    timeout(Duration::from_secs(30), overlapping_gets(Case::Pause))
        .await
        .unwrap();
}

#[tokio::test]
async fn disconnect_preserves_surviving_reader() {
    timeout(Duration::from_secs(30), overlapping_gets(Case::Disconnect))
        .await
        .unwrap();
}

async fn wait_empty(dir: &std::path::Path) {
    while dir.read_dir().unwrap().next().is_some() {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn all_readers_gone_stops_writer() {
    timeout(Duration::from_secs(10), overlapping_gets(Case::DropAll))
        .await
        .unwrap();
}

#[tokio::test]
async fn oversized_object_bypasses_without_replaying_probe() {
    timeout(Duration::from_secs(30), overlapping_gets(Case::OverBudget))
        .await
        .unwrap();
}

#[tokio::test]
async fn delayed_end_does_not_spawn_another_writer() {
    timeout(Duration::from_secs(30), overlapping_gets(Case::DelayedEnd))
        .await
        .unwrap();
}
