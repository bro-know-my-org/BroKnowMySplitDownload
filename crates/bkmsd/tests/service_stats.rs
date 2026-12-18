#[path = "../../bkmsd-core/tests/support/mod.rs"]
mod support;

use serde_json::Value;
use std::{process::Stdio, time::Duration};
use support::{Fault, Origin, content};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, Lines},
    net::TcpStream,
    process::{ChildStderr, Command},
    time::timeout,
};

const LEN: usize = 512 * 1024;

async fn snapshot(
    lines: &mut Lines<BufReader<ChildStderr>>,
    phase: &str,
    origin: &Origin,
    hits: usize,
    writes: usize,
) {
    let records = origin.records();
    let bytes: usize = records.iter().map(|r| r.sent).sum();
    let probes: usize = records
        .iter()
        .filter(|r| r.range.as_deref() == Some("bytes=0-0"))
        .map(|r| r.sent)
        .sum();
    loop {
        let line = lines.next_line().await.unwrap().unwrap();
        assert!(
            !line.contains("http://") && !line.contains("private-token"),
            "{line}"
        );
        let stats: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(stats["event"], "proxy_stats");
        if stats["phase"] == "running"
            && (phase == "stopped"
                || stats["upstream_bytes"].as_u64().unwrap() < bytes as u64
                || stats["cache_hit_bytes"].as_u64().unwrap() < hits as u64
                || stats["cache_write_bytes"].as_u64().unwrap() < writes as u64)
        {
            continue;
        }
        assert_eq!(stats["phase"], phase);
        assert_eq!(stats["requests"], records.len());
        assert_eq!(stats["upstream_bytes"], bytes);
        assert_eq!(stats["probe_bytes"], probes);
        assert_eq!(stats["cache_write_bytes"], writes);
        assert_eq!(stats["cache_hit_bytes"], hits);
        for key in ["rate_limits", "retries", "shared_bytes"] {
            assert_eq!(stats[key], 0, "{key}");
        }
        break;
    }
}

#[cfg(unix)]
async fn terminate(child: &tokio::process::Child) {
    let status = Command::new("kill")
        .args(["-TERM", &child.id().unwrap().to_string()])
        .status()
        .await
        .unwrap();
    assert!(status.success());
}

async fn exercise(forward: bool) {
    let origin = Origin::start(LEN, Fault::None).await;
    let root = tempfile::tempdir().unwrap();
    let base = origin.url.strip_suffix("/object").unwrap();
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_bkmsd"));
    cmd.current_dir(root.path())
        .args(["--threshold", "1", "--segment-size", "128KiB"]);
    if forward {
        cmd.args(["forward", "--tunnel-only", "--stats-secs", "1"]);
    } else {
        std::fs::write(
            root.path().join("service.toml"),
            format!("[proxy]\nupstream='{base}'\nstats_secs=1\ncache_dir='cache'\ncache_mib=8"),
        )
        .unwrap();
        cmd.args(["--config", "service.toml", "serve"]);
    }
    let mut child = cmd
        .args(["--listen", "127.0.0.1:0"])
        .kill_on_drop(true)
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(child.stderr.take().unwrap()).lines();
    let first = lines.next_line().await.unwrap().unwrap();
    let addr = first.strip_prefix("Listening on http://").expect(&first);
    let target = if forward { &origin.url } else { "/object" };
    let host = base.strip_prefix("http://").unwrap();
    let get =
        format!("GET {target}/private-token HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n");
    let writes = if forward { 0 } else { LEN };
    for attempt in 0..=usize::from(!forward) {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream.write_all(get.as_bytes()).await.unwrap();
        let mut response = Vec::new();
        stream.read_to_end(&mut response).await.unwrap();
        assert!(response.starts_with(b"HTTP/1.1 200 ") && response.ends_with(&content(LEN)));
        assert_eq!(
            origin.records().iter().map(|r| r.sent).sum::<usize>(),
            LEN + attempt + 1
        );
        snapshot(&mut lines, "running", &origin, attempt * LEN, writes).await;
    }
    #[cfg(unix)]
    {
        terminate(&child).await;
        snapshot(&mut lines, "stopped", &origin, writes, writes).await;
        assert!(child.wait().await.unwrap().success());
        assert!(lines.next_line().await.unwrap().is_none());
    }
}

#[tokio::test]
async fn serve_reports_cold_and_warm_cache_from_config() {
    timeout(Duration::from_secs(15), exercise(false))
        .await
        .unwrap();
}

#[tokio::test]
async fn forward_reports_http_from_cli() {
    timeout(Duration::from_secs(15), exercise(true))
        .await
        .unwrap();
}

#[tokio::test]
async fn zero_overrides_config_and_forward_defaults_to_silent() {
    let root = tempfile::tempdir().unwrap();
    std::fs::write(
        root.path().join("proxy.toml"),
        "[proxy]\nstats_secs=1\nupstream='http://localhost'",
    )
    .unwrap();
    for args in [
        &["--config", "proxy.toml", "serve", "--stats-secs", "0"][..],
        &["forward", "--tunnel-only"],
    ] {
        let mut proxy = Command::new(env!("CARGO_BIN_EXE_bkmsd"))
            .current_dir(root.path())
            .args(args)
            .args(["--listen", "127.0.0.1:0"])
            .kill_on_drop(true)
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut lines = BufReader::new(proxy.stderr.take().unwrap()).lines();
        let first = timeout(Duration::from_secs(10), lines.next_line())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(first.starts_with("Listening on http://"), "{first}");
        assert!(
            timeout(Duration::from_millis(1250), lines.next_line())
                .await
                .is_err()
        );
        #[cfg(unix)]
        timeout(Duration::from_secs(10), async {
            terminate(&proxy).await;
            assert!(lines.next_line().await.unwrap().is_none());
            assert!(proxy.wait().await.unwrap().success());
        })
        .await
        .unwrap();
        #[cfg(not(unix))]
        proxy.kill().await.unwrap();
    }
}
