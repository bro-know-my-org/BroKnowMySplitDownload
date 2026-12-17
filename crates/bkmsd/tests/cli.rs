#[path = "../../bkmsd-core/tests/support/mod.rs"]
mod support;

use sha2::{Digest, Sha256};
use std::{process::Stdio, time::Duration};
use support::{Fault, Origin, content};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::Command,
    time::timeout,
};

fn cli() -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_bkmsd"));
    cmd.kill_on_drop(true)
        .args(["--threshold", "1", "--segment-size", "128KiB"]);
    cmd
}

#[tokio::test]
async fn reverse_proxy_and_file_download() {
    let len = 1024 * 1024 + 3;
    let origin = Origin::start(len, Fault::None).await;
    let dir = tempfile::tempdir().unwrap();
    let mut proxy = cli()
        .args([
            "serve",
            "--listen",
            "127.0.0.1:0",
            "--upstream",
            origin.url.strip_suffix("/object").unwrap(),
        ])
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(proxy.stderr.take().unwrap()).lines();
    let line = timeout(Duration::from_secs(10), lines.next_line())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let url = format!("{}/object", line.strip_prefix("Listening on ").unwrap());
    let expected = content(len);
    let hash = format!("{:x}", Sha256::digest(&expected));
    let output = timeout(
        Duration::from_secs(15),
        cli()
            .current_dir(dir.path())
            .args(["download", "--no-accelerate", &url, "--sha256", &hash])
            .output(),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(std::fs::read(dir.path().join("object")).unwrap(), expected);
    assert_eq!(origin.records().len(), 10);
    assert_eq!(
        origin.records().iter().map(|r| r.sent).sum::<usize>(),
        len + 1
    );
    proxy.kill().await.unwrap();
}

#[tokio::test]
async fn bench_reports_actual_payload_for_each_run() {
    let len = 512 * 1024;
    let origin = Origin::start(len, Fault::None).await;
    let result = timeout(
        Duration::from_secs(15),
        cli()
            .args(["bench", &origin.url, "-c", "1,2,4,8,16"])
            .output(),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let rows = String::from_utf8(result.stdout).unwrap();
    let expected = [1, 2, 4, 8, 16];
    assert_eq!(rows.lines().count(), expected.len());
    for (row, concurrency) in rows.lines().zip(expected) {
        let value: serde_json::Value = serde_json::from_str(row).unwrap();
        assert_eq!(value["concurrency"], concurrency);
        assert_eq!(value["stats"]["upstream_bytes"], len + 1);
        assert_eq!(value["stats"]["requests"], 5);
        // The fixture explicitly closes each connection after one request.
        assert_eq!(value["stats"]["connections"], 5);
        assert_eq!(value["stats"]["connections_capped"], false);
        assert_eq!(value["stats"]["retries"], 0);
        assert!(value["amplification"].as_f64().unwrap() <= 1.001);
    }
    assert_eq!(
        origin.records().iter().map(|r| r.sent).sum::<usize>(),
        5 * (len + 1)
    );
}

/// Keep this separate from fast CI. The fixture generates data incrementally.
#[tokio::test]
#[ignore = "streams 256 MiB over loopback; run with --release --ignored"]
async fn large_stream_exceeds_engine_budget() {
    let len = 256 * 1024 * 1024;
    let origin = Origin::start(len, Fault::None).await;
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_bkmsd"));
    let mut child = cmd
        .kill_on_drop(true)
        .args(["bench", &origin.url, "-c", "4", "--no-progressive"])
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    #[cfg(target_os = "linux")]
    let mut peak_kib = 0_u64;
    let status = timeout(Duration::from_secs(120), async {
        loop {
            if let Some(status) = child.try_wait().unwrap() {
                break status;
            }
            #[cfg(target_os = "linux")]
            if let Ok(status) =
                std::fs::read_to_string(format!("/proc/{}/status", child.id().unwrap()))
                && let Some(rss) = status.lines().find_map(|s| s.strip_prefix("VmHWM:"))
            {
                peak_kib = peak_kib.max(rss.split_whitespace().next().unwrap().parse().unwrap());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(status.success());
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let line = lines.next_line().await.unwrap().unwrap();
    let report: serde_json::Value = serde_json::from_str(&line).unwrap();
    assert_eq!(report["bytes"], len);
    assert_eq!(report["stats"]["upstream_bytes"], len + 1);
    assert_eq!(origin.records().len(), 129);
    assert_eq!(
        origin.records().iter().map(|r| r.sent).sum::<usize>(),
        len + 1
    );
    #[cfg(target_os = "linux")]
    eprintln!("Sampled child VmHWM: {peak_kib} KiB");
    eprintln!("{line}");
}

/// Measure consumption at the TCP client, not at the engine's output queue.
/// The downstream kernel and Hyper can buffer additional frames.
#[tokio::test]
#[ignore = "loopback proxy cancellation experiment"]
async fn proxy_cancel_cost() {
    let mut baseline = 0;
    let mut progressive = 0;
    for (workers, part) in [(4, "2MiB"), (8, "2MiB"), (4, "512KiB")] {
        let fixed = measure_cancel_cost(workers, part, "--no-progressive").await;
        let ramped = measure_cancel_cost(workers, part, "--progressive").await;
        eprintln!(
            "workers={workers} part={part} saved_bytes={}",
            fixed as i64 - ramped as i64
        );
        baseline += fixed;
        progressive += ramped;
    }
    // Buffering varies by run. Compare total excess traffic across the matrix.
    assert!(
        progressive < baseline,
        "extra bytes: progressive={progressive} baseline={baseline}"
    );
}

async fn measure_cancel_cost(workers: usize, part: &str, mode: &str) -> usize {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpSocket;
    use tokio::time::sleep;
    const MIB: usize = 1 << 20;
    let origin = Origin::start(32 * MIB, Fault::DelayedEnd(Duration::from_millis(100))).await;
    let mut proxy = Command::new(env!("CARGO_BIN_EXE_bkmsd"))
        .kill_on_drop(true)
        .args([
            "serve",
            mode,
            "--listen",
            "127.0.0.1:0",
            "--upstream",
            origin.url.strip_suffix("/object").unwrap(),
            "--segment-size",
            part,
            "-c",
            &workers.to_string(),
        ])
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(proxy.stderr.take().unwrap()).lines();
    let extra = timeout(Duration::from_secs(15), async {
        let addr = lines.next_line().await.unwrap().unwrap();
        let socket = TcpSocket::new_v4().unwrap();
        socket.set_recv_buffer_size(65536).unwrap();
        let mut socket = socket
            .connect(
                addr.strip_prefix("Listening on http://")
                    .unwrap()
                    .parse()
                    .unwrap(),
            )
            .await
            .unwrap();
        socket
            .write_all(b"GET /object HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await
            .unwrap();
        let mut client = BufReader::new(socket);
        let mut line = String::new();
        client.read_line(&mut line).await.unwrap();
        assert!(line.starts_with("HTTP/1.1 200 "));
        loop {
            line.clear();
            assert!(client.read_line(&mut line).await.unwrap() > 0);
            if line == "\r\n" {
                break;
            }
        }
        let mut prefix = vec![0; 2 * MIB];
        client.read_exact(&mut prefix).await.unwrap();
        assert_eq!(prefix, content(prefix.len()));
        sleep(Duration::from_millis(600)).await;
        let at_drop = origin.records().len();
        drop(client);
        sleep(Duration::from_millis(250)).await;
        let records = origin.records();
        // Up to one window of requests may still be reaching the origin.
        assert!(records.len() <= at_drop + workers);
        let sent = records.iter().map(|r| r.sent).sum::<usize>();
        let mut seen = std::collections::HashSet::new();
        for r in &records {
            assert!(seen.insert(r.range.as_deref().unwrap()));
        }
        assert!(sent > prefix.len() && sent < 32 * MIB + 1);
        sleep(Duration::from_millis(200)).await;
        assert_eq!(origin.records().len(), records.len());
        assert_eq!(origin.records().iter().map(|r| r.sent).sum::<usize>(), sent);
        eprintln!(
            "mode={mode} workers={workers} part={part} received={} sent={sent} extra={} requests={}",
            prefix.len(),
            sent - prefix.len() - 1,
            records.len()
        );
        sent - prefix.len() - 1
    })
    .await
    .unwrap();
    proxy.kill().await.unwrap();
    extra
}

#[tokio::test]
async fn timeout_reports_partial_first_segment_and_removes_temporary_file() {
    let origin = Origin::start(256 * 1024, Fault::StallOnce(8192)).await;
    let dir = tempfile::tempdir().unwrap();
    let output = timeout(
        Duration::from_secs(10),
        cli()
            .current_dir(dir.path())
            .args([
                "download",
                &format!("{}?token=redacted-test", origin.url),
                "-c",
                "1",
                "--adaptive",
                "--timeout-secs",
                "2",
                "--progress-secs",
                "1",
            ])
            .output(),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    assert_eq!(dir.path().read_dir().unwrap().count(), 0);
    let log = String::from_utf8(output.stderr).unwrap();
    assert!(!log.contains("redacted-test"));
    let events: Vec<serde_json::Value> = log
        .lines()
        .filter(|s| s.starts_with('{'))
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(events.len(), 2, "{log}");
    assert_eq!(events[0]["event"], "progress");
    assert_eq!(events[1]["event"], "timeout");
    assert_eq!(events[1]["bytes"], 0);
    assert_eq!(events[1]["adaptive"], true);
    assert_eq!(events[1]["upstream_bytes"], 8193);
}

#[tokio::test]
async fn failed_bench_reports_before_headers() {
    let origin = Origin::start(256 * 1024, Fault::BadRange).await;
    let output = timeout(
        Duration::from_secs(15),
        cli().args(["bench", &origin.url, "-c", "1"]).output(),
    )
    .await
    .expect("bench did not exit after malformed response")
    .unwrap();
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    let log = String::from_utf8(output.stderr).unwrap();
    let row: serde_json::Value =
        serde_json::from_str(log.lines().find(|s| s.starts_with('{')).unwrap()).unwrap();
    assert_eq!(row["event"], "failed");
    assert_eq!(row["stats"]["requests"], 2);
    assert_eq!(row["bytes"], 0);
}
