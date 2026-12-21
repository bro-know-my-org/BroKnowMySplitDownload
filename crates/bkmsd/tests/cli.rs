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
    let mut baseline = None;
    for language in ["en", "zh-CN"] {
        let origin = Origin::start(256 * 1024, Fault::StallOnce(8192)).await;
        let dir = tempfile::tempdir().unwrap();
        let output = timeout(
            Duration::from_secs(10),
            cli()
                .env("BKMSD_LANG", language)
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
        let mut events: Vec<serde_json::Value> = log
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
        for event in &mut events {
            assert!(
                event
                    .as_object_mut()
                    .unwrap()
                    .remove("elapsed_ms")
                    .unwrap()
                    .is_number()
            );
        }
        let result = (output.status.code(), events);
        assert_eq!(baseline.get_or_insert_with(|| result.clone()), &result);
    }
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

fn help_process(root: &std::path::Path) -> std::process::Command {
    let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_bkmsd"));
    command
        .current_dir(root)
        .env_remove("BKMSD_LANG")
        .env("LC_ALL", "C")
        .env_remove("LC_MESSAGES")
        .env_remove("LANG")
        .env("BKMSD_STATS_DIR", root.join("unused-stats"));
    command
}

fn stdout(output: std::process::Output) -> String {
    assert!(output.status.success(), "{:?}", output);
    assert!(output.stderr.is_empty(), "{:?}", output);
    String::from_utf8(output.stdout).unwrap()
}

#[test]
fn help_uses_flag_environment_and_config_and_keeps_clap_syntax() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    std::fs::write(root.join("pref.toml"), "[ui]\nlanguage = 'ZH_cn'\n").unwrap();
    let command = || help_process(root);
    for (env, args, expected) in [
        (
            Some("en-US"),
            &[
                "--config=pref.toml",
                "stats",
                "export",
                "--lang=zh-CN",
                "--help",
            ][..],
            "将统计导出为 CSV 或 JSON",
        ),
        (
            Some("EN_us"),
            &["--config", "pref.toml", "help", "stats", "export"],
            "Export statistics as CSV or JSON",
        ),
        (
            None,
            &["--config", "pref.toml", "help", "stats", "export"],
            "将统计导出为 CSV 或 JSON",
        ),
        (
            Some("not-a-language"),
            &["--config", "pref.toml", "-h"],
            "下载或代理 HTTP 文件",
        ),
        (
            Some(""),
            &["stats", "--config=pref.toml", "-h"],
            "查询本机流量",
        ),
        (
            Some("en"),
            &["help", "stats", "--lang", "zh"],
            "查询本机流量",
        ),
        (
            None,
            &["stats", "help", "export", "--config", "pref.toml"],
            "将统计导出为 CSV 或 JSON",
        ),
    ] {
        let mut process = command();
        if let Some(env) = env {
            process.env("BKMSD_LANG", env);
        }
        let help = stdout(process.args(args).output().unwrap());
        assert!(help.contains(expected) && help.contains("--lang"), "{help}");
    }
    let export_help = stdout(
        command()
            .args(["stats", "help", "export", "--lang=zh"])
            .output()
            .unwrap(),
    );
    assert!(
        export_help.contains("[默认值：totals]") && export_help.contains("[可选值：csv, json]")
    );
    let english = stdout(
        command()
            .args(["--lang", "en", "--version"])
            .output()
            .unwrap(),
    );
    let chinese = stdout(command().args(["--lang", "zh", "-V"]).output().unwrap());
    assert_eq!(english, chinese);
    assert!(english.starts_with("bkmsd "));
    assert!(
        stdout(
            command()
                .args(["--lang", "zh", "help", "help"])
                .output()
                .unwrap()
        )
        .contains("显示子命令的帮助")
    );
    assert_eq!(std::fs::read_dir(root).unwrap().count(), 1);
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn informational_and_invalid_commands_do_not_read_stream_config() {
    let dir = tempfile::tempdir().unwrap();
    for (args, code) in [
        (&["status", "--help"][..], 0),
        (&["--version"][..], 0),
        (&["unknown-command"][..], 2),
    ] {
        let mut cmd = Command::from(help_process(dir.path()));
        let mut child = cmd
            .args(["--config", "/proc/self/fd/0"])
            .args(args)
            .kill_on_drop(true)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let _held_open = child.stdin.take().unwrap();
        let result = timeout(Duration::from_secs(5), child.wait_with_output())
            .await
            .expect("command waited for configuration input")
            .unwrap();
        assert_eq!(result.status.code(), Some(code));
    }
}

#[test]
fn statistics_path_errors_use_the_requested_language() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let absolute_file = root.join("not-a-directory");
    std::fs::write(&absolute_file, "").unwrap();
    for (path, expected) in [
        (
            std::path::Path::new("relative"),
            "BKMSD_STATS_DIR 必须是绝对路径",
        ),
        (absolute_file.as_path(), "统计路径必须是普通文件或目录"),
    ] {
        let result = help_process(root)
            .env("BKMSD_STATS_DIR", path)
            .args(["stats", "history", "--lang", "zh", "--json"])
            .output()
            .unwrap();
        assert_eq!(result.status.code(), Some(1));
        assert!(result.stdout.is_empty());
        assert!(String::from_utf8(result.stderr).unwrap().contains(expected));
    }
}

#[test]
fn help_tolerates_bad_config_but_normal_execution_rejects_it() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    std::fs::write(root.join("broken.toml"), "[ui]\nlanguage = 'unknown'\n").unwrap();
    std::fs::write(root.join("bad-syntax.toml"), "[invalid").unwrap();
    for path in ["missing.toml", "broken.toml", "bad-syntax.toml"] {
        let cmd = || {
            let mut cmd = help_process(root);
            cmd.args(["--lang", "zh", "--config", path, "doctor"]);
            cmd
        };
        let help = stdout(cmd().arg("--help").output().unwrap());
        assert!(help.contains("诊断本机代理"));
        let run = cmd().arg("--json").output().unwrap();
        assert_eq!(run.status.code(), Some(1));
        assert!(run.stdout.is_empty());
        let error = String::from_utf8(run.stderr).unwrap();
        assert!(error.contains("配置") && !error.contains(path) && !error.contains("unknown"));
    }
    let invalid = help_process(root)
        .args(["status", "--lang", "invalid"])
        .output()
        .unwrap();
    assert_eq!(invalid.status.code(), Some(2));
    assert!(invalid.stdout.is_empty());
    assert_eq!(std::fs::read_dir(root).unwrap().count(), 2);
}

#[cfg(target_os = "linux")]
#[test]
fn automatic_help_respects_message_locale_precedence() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("pref.toml"), "[ui]\nlanguage = 'zh'\n").unwrap();
    for (lc_all, messages, lang, args, expected) in [
        (
            "C",
            "zh_CN.UTF-8",
            "zh_TW",
            &[][..],
            "Download or proxy HTTP files",
        ),
        ("", "zh_Hant.UTF-8@pinyin", "C", &[], "下载或代理 HTTP 文件"),
        (
            "",
            "POSIX",
            "zh_CN.UTF-8",
            &[],
            "Download or proxy HTTP files",
        ),
        ("", "", "zh_HK.UTF-8", &[], "下载或代理 HTTP 文件"),
        (
            "C",
            "",
            "zh_CN.UTF-8",
            &["--config", "pref.toml", "--lang=auto"],
            "Download or proxy HTTP files",
        ),
    ] {
        let text = stdout(
            help_process(dir.path())
                .env("LC_ALL", lc_all)
                .env("LC_MESSAGES", messages)
                .env("LANG", lang)
                .env("LANGUAGE", "fr:en")
                .args(args)
                .arg("--help")
                .output()
                .unwrap(),
        );
        assert!(text.starts_with(expected), "{text}");
    }
    let text = stdout(
        help_process(dir.path())
            .env("LC_ALL", "zh_CN.UTF-8")
            .env("BKMSD_LANG", "auto")
            .arg("--help")
            .output()
            .unwrap(),
    );
    assert!(text.starts_with("下载或代理 HTTP 文件"));
}

#[cfg(unix)]
#[test]
fn config_help_preserves_non_utf8_paths_in_both_argument_forms() {
    use std::{ffi::OsStr, os::unix::ffi::OsStrExt as _};

    let dir = tempfile::tempdir().unwrap();
    let filename = OsStr::from_bytes(b"lang-\xff.toml");
    match std::fs::write(dir.path().join(filename), "[ui]\nlanguage='zh'\n") {
        Ok(()) => {}
        #[cfg(target_os = "macos")]
        Err(error)
            if rustix::io::Errno::from_io_error(&error) == Some(rustix::io::Errno::ILSEQ) =>
        {
            eprintln!("skipping non-UTF-8 config path check: the filesystem rejected the filename");
            return;
        }
        Err(error) => panic!("failed to write non-UTF-8 config fixture: {error}"),
    }
    let separate = help_process(dir.path())
        .arg("--config")
        .arg(filename)
        .args(["status", "--help"])
        .output()
        .unwrap();
    let joined = help_process(dir.path())
        .arg(OsStr::from_bytes(b"--config=lang-\xff.toml"))
        .args(["status", "--help"])
        .output()
        .unwrap();
    let help = stdout(separate);
    assert_eq!(help, stdout(joined));
    assert!(help.contains("显示本机代理"));
}

#[test]
fn language_flag_after_double_dash_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let output = help_process(dir.path())
        .args(["status", "--", "--lang=zh"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
}

#[test]
fn invalid_language_is_rejected_before_nested_help() {
    let dir = tempfile::tempdir().unwrap();
    for args in [
        &["--lang", "invalid", "stats", "--help"][..],
        &["help", "stats", "--lang=invalid"],
        &["stats", "help", "export", "--lang", "invalid"],
        &["--lang=", "--help"],
    ] {
        let output = help_process(dir.path()).args(args).output().unwrap();
        assert_eq!(output.status.code(), Some(2), "{args:?}");
        assert!(output.stdout.is_empty());
        assert!(String::from_utf8_lossy(&output.stderr).contains("--lang"));
    }
}
