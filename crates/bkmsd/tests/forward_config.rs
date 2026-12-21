use serde_json::{Value, json};
use std::{
    fs,
    net::{SocketAddr, TcpListener},
    path::Path,
    process::{Output, Stdio},
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::Command,
    time::timeout,
};

const LIMIT: Duration = Duration::from_secs(10);

fn forward(root: &Path, config: &str) -> Command {
    fs::write(root.join("service.toml"), config).unwrap();
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_bkmsd"));
    cmd.kill_on_drop(true)
        .current_dir(root)
        .args(["--config", "service.toml", "forward"]);
    cmd
}

async fn check(mut cmd: Command, args: &[&str]) -> Output {
    timeout(LIMIT, cmd.arg("--check").args(args).output())
        .await
        .unwrap()
        .unwrap()
}

fn report(out: Output) -> Value {
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout).unwrap()
}

#[tokio::test]
async fn check_isolates_proxy_and_resolves_overrides_without_binding() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let proxy = "[proxy]\nlisten='127.0.0.1:1234'\nstats_secs=5\ncache_dir=''";
    assert_eq!(
        report(check(forward(root, proxy), &[]).await),
        json!({"listen":"127.0.0.1:8899","stats_secs":0,"tls_origin":null})
    );
    let occupied = TcpListener::bind("127.0.0.1:0").unwrap();
    let listen = occupied.local_addr().unwrap();
    let config = format!("{proxy}\n[forward]\nlisten='{listen}'\nstats_secs=8");
    assert_eq!(
        report(check(forward(root, &config), &[]).await),
        json!({"listen":listen,"stats_secs":8,"tls_origin":null})
    );
    let args = ["--listen", "127.0.0.1:0", "--stats-secs", "0"];
    assert_eq!(
        report(check(forward(root, &config), &args).await),
        json!({"listen":"127.0.0.1:0","stats_secs":0,"tls_origin":null})
    );
}

#[tokio::test]
async fn check_rejects_unsafe_bind_and_incomplete_tls() {
    let tmp = tempfile::tempdir().unwrap();
    let tls = "TLS origin, certificate and key must be provided together";
    for (options, diagnostic) in [
        ("listen='0.0.0.0:0'", "proxy requires a loopback address"),
        ("tls_origin='example.org:443'", tls),
        ("tls_cert='cert.pem'", tls),
        ("tls_key='private-marker.pem'", tls),
    ] {
        let config = format!("[forward]\n{options}");
        let mut command = forward(tmp.path(), &config);
        command.env("BKMSD_LANG", "en");
        let out = check(command, &[]).await;
        assert_eq!(out.status.code(), Some(1), "{options}");
        assert!(String::from_utf8_lossy(&out.stderr).contains(diagnostic));
        assert!(out.stdout.is_empty());
        assert!(!String::from_utf8_lossy(&out.stderr).contains("private-marker"));
    }
}

#[tokio::test]
async fn forward_binds_ephemeral_port_from_config() {
    let tmp = tempfile::tempdir().unwrap();
    let config = "[forward]\nlisten='127.0.0.1:0'";
    assert_eq!(
        report(check(forward(tmp.path(), config), &[]).await)["listen"],
        "127.0.0.1:0"
    );
    let start = async || {
        let mut child = forward(tmp.path(), config)
            .args(["--tunnel-only", "--lang", "zh-CN"])
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut lines = BufReader::new(child.stderr.take().unwrap()).lines();
        let next = timeout(LIMIT, lines.next_line()).await.unwrap();
        let line = next.unwrap().unwrap();
        let listen = line.strip_prefix("Listening on http://").unwrap();
        let addr: SocketAddr = listen.parse().unwrap();
        assert_eq!(addr.ip().to_string(), "127.0.0.1");
        assert_ne!(addr.port(), 0);
        (child, addr)
    };
    let (mut child, first) = start().await;
    let (mut other, second) = start().await;
    assert_ne!(first, second);
    other.kill().await.unwrap();
    child.kill().await.unwrap();
}

#[tokio::test]
async fn local_ca_is_opt_in_and_check_is_read_only() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let config = "[forward]\nca_dir='private-ca'";
    let result = report(check(forward(root, config), &[]).await);
    assert_eq!(result["ca_port"], 443);
    assert!(!root.join("private-ca").exists());
    for invalid in [
        "ca_port=443",
        "ca_dir=''",
        "ca_dir='private-ca'\nca_port=0",
        "ca_dir='private-ca'\ntls_origin='example.org:443'",
    ] {
        let cmd = forward(root, &format!("[forward]\n{invalid}"));
        assert!(!check(cmd, &[]).await.status.success(), "{invalid}");
    }
}

#[tokio::test]
async fn directory_override_preserves_configured_ca_port() {
    let tmp = tempfile::tempdir().unwrap();
    let cmd = forward(tmp.path(), "[forward]\nca_dir='first'\nca_port=8443");
    assert_eq!(
        report(check(cmd, &["--ca-dir", "second"]).await)["ca_port"],
        8443
    );
}

#[tokio::test]
async fn invalid_engine_limits_never_create_ca_files() {
    let tmp = tempfile::tempdir().unwrap();
    let output = forward(tmp.path(), "[forward]\nca_dir='private-ca'")
        .args(["--concurrency", "0"])
        .output()
        .await
        .unwrap();
    assert!(!output.status.success());
    assert!(!tmp.path().join("private-ca").exists());
}

#[tokio::test]
async fn uninitialized_explicit_ca_requires_upstream_trust() {
    let tmp = tempfile::tempdir().unwrap();
    let mut cmd = forward(tmp.path(), "[forward]\nca_dir='private-ca'");
    let empty = tmp.path().join("empty");
    fs::create_dir(&empty).unwrap();
    fs::write(tmp.path().join("empty.pem"), "").unwrap();
    cmd.env("SSL_CERT_DIR", empty)
        .env("SSL_CERT_FILE", tmp.path().join("empty.pem"));
    assert!(!check(cmd, &[]).await.status.success());
    assert!(!tmp.path().join("private-ca").exists());
}
