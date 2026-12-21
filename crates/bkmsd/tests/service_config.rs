use serde_json::{Value, json};
use std::{
    fs,
    io::ErrorKind,
    net::TcpListener,
    path::Path,
    process::{Output, Stdio},
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::Command,
    time::timeout,
};

const CACHE: &str = "cache_dir='cache'\ncache_mib=8";
const SPOOL: &str = "coalesce_dir='spool'\ncoalesce_mib=16";
const PROXY: &str = "[proxy]\nlisten='127.0.0.1:0'\nupstream='http://localhost/'";

fn serve(root: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_bkmsd"));
    cmd.kill_on_drop(true)
        .current_dir(root)
        .args(["--config", "etc/service.toml", "serve"]);
    cmd
}

async fn run(cmd: &mut Command) -> Output {
    timeout(Duration::from_secs(10), cmd.output())
        .await
        .unwrap()
        .unwrap()
}

async fn check(root: &Path, args: &[&str]) -> Value {
    let out = run(serve(root)
        .env("BKMSD_LANG", "en")
        .arg("--check")
        .args(args))
    .await;
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout).unwrap()
}

#[tokio::test]
async fn check_resolves_modes_without_binding_connecting_or_creating_directories() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    fs::create_dir(root.join("etc")).unwrap();
    let occupied = TcpListener::bind("127.0.0.1:0").unwrap();
    let listen = occupied.local_addr().unwrap().to_string();
    let origin = TcpListener::bind("127.0.0.1:0").unwrap();
    origin.set_nonblocking(true).unwrap();
    let upstream = format!("http://{}/", origin.local_addr().unwrap());
    let proxy = format!("[proxy]\nlisten='{listen}'\nupstream='{upstream}'");
    for (options, args, mode, budget) in [
        ("", &[][..], "direct", None),
        (CACHE, &[], "persistent", Some(8)),
        (SPOOL, &[], "coalesce", Some(16)),
        (CACHE, &["--cache-mib", "12"], "persistent", Some(12)),
        (SPOOL, &["--coalesce-mib", "20"], "coalesce", Some(20)),
        (CACHE, &["--coalesce-dir", "cli"], "coalesce", Some(1024)),
        (SPOOL, &["--cache-dir", "cli"], "persistent", Some(1024)),
    ] {
        fs::write(root.join("etc/service.toml"), format!("{proxy}\n{options}")).unwrap();
        assert_eq!(
            check(root, args).await,
            json!({"listen": listen, "upstream": upstream, "mode": mode, "budget_mib": budget})
        );
        assert_eq!(origin.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
        assert_eq!(fs::read_dir(root).unwrap().count(), 1);
        assert_eq!(fs::read_dir(root.join("etc")).unwrap().count(), 1);
    }
}

#[tokio::test]
async fn check_rejects_invalid_service_settings() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    fs::create_dir(root.join("etc")).unwrap();
    fs::write(root.join("etc/service.toml"), PROXY).unwrap();
    assert_eq!(check(root, &[]).await["mode"], "direct");
    #[rustfmt::skip]
    let cases = [
        ("cache_mib=8", &[][..], "proxy.cache_mib requires proxy.cache_dir"),
        ("coalesce_mib=8", &[], "proxy.coalesce_mib requires proxy.coalesce_dir"),
        ("cache_dir='cache'\ncoalesce_dir='spool'", &[], "conflicting proxy directories"),
        ("", &["--cache-mib", "8"], "--cache-mib requires a cache directory"),
        (CACHE, &["--coalesce-mib", "8"], "--coalesce-mib requires a sharing directory"),
        ("", &["--upstream", "http://localhost/path"], "upstream must be an HTTP(S) origin"),
        ("", &["--listen", "0.0.0.0:8080"], "proxy requires a loopback address"),
        (CACHE, &["--cache-mib", "1"], "cache must fit at least one segment"),
        (SPOOL, &["--coalesce-mib", "0"], "invalid shared spool budget"),
        (CACHE, &["--no-accelerate"], "persistent proxy cache requires acceleration"),
    ];
    for (options, args, diagnostic) in cases {
        fs::write(root.join("etc/service.toml"), format!("{PROXY}\n{options}")).unwrap();
        let out = run(serve(root)
            .env("BKMSD_LANG", "en")
            .arg("--check")
            .args(args))
        .await;
        assert_eq!(out.status.code(), Some(1), "{options} {args:?}");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(stderr.contains(diagnostic), "{stderr}");
        assert!(out.stdout.is_empty());
    }
}

async fn start(root: &Path, args: &[&str]) -> tokio::process::Child {
    let mut child = serve(root)
        .args(args)
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut line = String::new();
    let mut reader = BufReader::new(child.stderr.as_mut().unwrap());
    timeout(Duration::from_secs(10), reader.read_line(&mut line))
        .await
        .unwrap()
        .unwrap();
    assert!(line.starts_with("Listening on http://127.0.0.1:"), "{line}");
    child
}

#[tokio::test]
async fn serve_locks_config_relative_cache_and_honors_cli_directory() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    fs::create_dir(root.join("etc")).unwrap();
    let mut servers = Vec::new();
    for (options, args, dir) in [
        (SPOOL, &[][..], "etc/spool"),
        (CACHE, &[], "etc/cache"),
        (CACHE, &["--cache-dir", "cli"], "cli"),
    ] {
        fs::write(root.join("etc/service.toml"), format!("{PROXY}\n{options}")).unwrap();
        let child = start(root, args).await;
        assert!(root.join(dir).is_dir());
        servers.push(child);
    }
    assert!(!root.join("cache").exists());
    assert_eq!(check(root, &[]).await["mode"], "persistent");
    assert!(!run(&mut serve(root)).await.status.success());
    for mut child in servers {
        child.kill().await.unwrap();
    }
    start(root, &[]).await.kill().await.unwrap();
}
