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
    assert_eq!(rows.lines().count(), 5);
    for row in rows.lines() {
        let value: serde_json::Value = serde_json::from_str(row).unwrap();
        assert_eq!(value["stats"]["upstream_bytes"], len + 1);
        assert_eq!(value["stats"]["requests"], 5);
        assert_eq!(value["stats"]["retries"], 0);
        assert!(value["amplification"].as_f64().unwrap() <= 1.001);
    }
    assert_eq!(
        origin.records().iter().map(|r| r.sent).sum::<usize>(),
        5 * (len + 1)
    );
}
