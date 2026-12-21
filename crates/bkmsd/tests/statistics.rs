#[path = "../../bkmsd-core/tests/support/mod.rs"]
mod support;

use serde_json::Value;
use std::{
    fs,
    net::SocketAddr,
    path::PathBuf,
    process::{Output, Stdio},
    time::Duration,
};
use support::{Fault, Origin, content};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, Lines},
    net::{TcpListener, TcpStream},
    process::{Child, ChildStderr, Command},
    time::{Instant, sleep, timeout},
};

const LIMIT: Duration = Duration::from_secs(20);
const FILE_LEN: usize = 2048;
const TARGET: &str = "/stats-private-filename.bin?q=stats-private-query";
const AUTH: &str = "stats-private-auth";
const COOKIE: &str = "stats-private-cookie";
const UPLOAD: &[u8] = b"stats-private-upload\x00\xff";
const REPLY: &[u8] = b"stats-private-response-payload\xff\x00";

const METRICS: &str = "
    upstream_bytes upstream_upload_bytes client_received_bytes client_sent_bytes
    file_written_bytes stream_bytes segment_bytes probe_bytes retry_bytes discarded_segment_bytes
    tunnel_download_bytes tunnel_upload_bytes cache_hit_bytes cache_write_bytes shared_bytes
    requests logical_requests segment_requests probe_requests retry_requests rate_limits
    started_tasks completed_tasks failed_tasks cancelled_tasks accelerated_tasks
    tunnels errors dropped_records
";

struct Sandbox {
    root: tempfile::TempDir,
    directory: PathBuf,
    default_directory: PathBuf,
}

impl Sandbox {
    fn new(mode: &str, explicit_directory: bool, options: &str) -> Self {
        let root = tempfile::tempdir().unwrap();
        let directory = root.path().join("stats");
        let setting = if explicit_directory {
            format!(
                "directory={}\n",
                toml::Value::String(directory.display().to_string())
            )
        } else {
            String::new()
        };
        fs::write(
            root.path().join("service.toml"),
            format!(
                "[stats]\nmode='{mode}'\n{setting}flush_secs=1\nsample_secs=1\nrecord_filenames=false\n{options}"
            ),
        )
        .unwrap();
        let default_directory = if explicit_directory {
            root.path().join("default-stats")
        } else {
            directory.clone()
        };
        Self {
            root,
            directory,
            default_directory,
        }
    }

    fn cli(&self) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_bkmsd"));
        command
            .current_dir(self.root.path())
            .env("BKMSD_STATS_DIR", &self.default_directory)
            .env("BKMSD_LANG", "en")
            .env("TOKIO_WORKER_THREADS", "2")
            .args(["--config", "service.toml"])
            .kill_on_drop(true);
        command
    }

    async fn run(&self, args: &[&str]) -> Output {
        let output = timeout(LIMIT, self.cli().args(args).output())
            .await
            .expect("CLI timed out")
            .unwrap();
        assert!(
            output.status.success(),
            "{args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        output
    }

    async fn query(&self, kind: &str) -> Value {
        let args = if kind == "status" {
            vec!["status", "--json"]
        } else {
            vec!["stats", kind, "--json"]
        };
        let output = self.run(&args).await;
        let doc: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(doc["schema_version"], 1, "{doc}");
        let expected = if matches!(kind, "total" | "today") {
            "totals"
        } else {
            kind
        };
        assert_eq!(doc["kind"], expected, "{doc}");
        doc.get("data").unwrap().clone()
    }

    async fn totals(&self, kind: &str) -> Value {
        let data = self.query(kind).await;
        for field in ["from_utc", "to_utc"] {
            assert!(data.get(field).is_some(), "{data}");
        }
        assert_metrics(&data["metrics"]);
        data["metrics"].clone()
    }

    async fn wait_total(&self, metric: &str, count: u64) -> Value {
        let deadline = Instant::now() + LIMIT;
        loop {
            let status = self.query("status").await;
            if status["database"]["state"] == "ready" {
                let totals = self.totals("total").await;
                if totals[metric].as_u64().unwrap() >= count {
                    return totals;
                }
            }
            assert!(Instant::now() < deadline, "{metric} never reached {count}");
            sleep(Duration::from_millis(100)).await;
        }
    }

    async fn start(&self, upstream: Option<&str>, legacy: bool) -> Server {
        let mut command = self.cli();
        command.arg("--no-accelerate");
        if let Some(upstream) = upstream {
            command.args(["serve", "--upstream", upstream]);
        } else {
            command.args(["forward", "--tunnel-only"]);
        }
        if legacy {
            command.args(["--stats-secs", "1"]);
        }
        let mut child = command
            .args(["--listen", "127.0.0.1:0"])
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut lines = BufReader::new(child.stderr.take().unwrap()).lines();
        let listen = timeout(LIMIT, async {
            let mut messages = Vec::new();
            loop {
                let line = lines
                    .next_line()
                    .await
                    .unwrap()
                    .unwrap_or_else(|| panic!("proxy exited before listening: {messages:?}"));
                if let Some(address) = line.strip_prefix("Listening on http://") {
                    break address.parse().unwrap();
                }
                messages.push(line);
            }
        })
        .await
        .expect("proxy did not listen");
        Server {
            child,
            lines,
            listen,
        }
    }

    fn database(&self) -> PathBuf {
        self.directory.join("traffic.sqlite3")
    }
}

struct Server {
    child: Child,
    lines: Lines<BufReader<ChildStderr>>,
    listen: SocketAddr,
}

impl Server {
    async fn stop(mut self) {
        #[cfg(unix)]
        {
            use rustix::process::{Pid, Signal, kill_process};
            kill_process(
                Pid::from_raw(self.child.id().unwrap() as i32).unwrap(),
                Signal::TERM,
            )
            .unwrap();
            assert!(
                timeout(LIMIT, self.child.wait())
                    .await
                    .unwrap()
                    .unwrap()
                    .success()
            );
        }
        #[cfg(not(unix))]
        self.child.kill().await.unwrap();
    }
}

fn assert_metrics(metrics: &Value) {
    for key in METRICS.split_whitespace() {
        assert!(metrics[key].as_u64().is_some(), "{key}: {metrics}");
    }
}

async fn read_headers(reader: &mut BufReader<TcpStream>) -> String {
    let mut head = String::new();
    loop {
        let mut line = String::new();
        assert_ne!(reader.read_line(&mut line).await.unwrap(), 0, "{head}");
        if line == "\r\n" {
            return head;
        }
        head.push_str(&line);
    }
}

async fn send(listen: SocketAddr, headers: &str, body: &[u8]) -> BufReader<TcpStream> {
    let mut stream = TcpStream::connect(listen).await.unwrap();
    let mut request = headers.as_bytes().to_vec();
    request.extend_from_slice(body);
    stream.write_all(&request).await.unwrap();
    let mut reader = BufReader::new(stream);
    let response = read_headers(&mut reader).await;
    assert!(response.starts_with("HTTP/1.1 200 "), "{response}");
    reader
}

async fn post(proxy: &Server, origin: &TcpListener, forward: bool) {
    let address = origin.local_addr().unwrap();
    let origin_response = async {
        let (stream, _) = origin.accept().await.unwrap();
        let mut reader = BufReader::new(stream);
        let head = read_headers(&mut reader).await;
        assert!(
            head.starts_with(&format!("POST {TARGET} HTTP/1.1\r\n")),
            "{head}"
        );
        assert!(head.contains(AUTH) && head.contains(COOKIE), "{head}");
        let mut body = vec![0; UPLOAD.len()];
        reader.read_exact(&mut body).await.unwrap();
        assert_eq!(body, UPLOAD);
        reader
            .get_mut()
            .write_all(
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    REPLY.len()
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        reader.get_mut().write_all(REPLY).await.unwrap();
    };
    let client = async {
        let target = if forward {
            format!("http://{address}{TARGET}")
        } else {
            TARGET.to_owned()
        };
        let head = format!(
            "POST {target} HTTP/1.1\r\nHost: {address}\r\nAuthorization: Bearer {AUTH}\r\nCookie: token={COOKIE}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            UPLOAD.len()
        );
        let mut reader = send(proxy.listen, &head, UPLOAD).await;
        let mut body = Vec::new();
        reader.read_to_end(&mut body).await.unwrap();
        assert_eq!(body, REPLY);
    };
    timeout(LIMIT, async {
        tokio::join!(origin_response, client);
    })
    .await
    .expect("POST exchange timed out");
}

fn assert_private(bytes: &[u8]) {
    let marker = b"stats-private-";
    assert!(
        !bytes.windows(marker.len()).any(|window| window == marker),
        "private fixture data was recorded"
    );
}

#[tokio::test]
async fn forward_and_reverse_post_count_each_direction_and_keep_legacy_json() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", origin.local_addr().unwrap());
    for (upstream, mode) in [(None, "basic"), (Some(base.as_str()), "detailed")] {
        let stats = Sandbox::new(mode, true, "");
        let mut proxy = stats.start(upstream, true).await;
        post(&proxy, &origin, upstream.is_none()).await;
        let totals = stats
            .wait_total("client_received_bytes", REPLY.len() as u64)
            .await;
        assert_eq!(totals["upstream_bytes"], REPLY.len());
        assert_eq!(totals["client_received_bytes"], REPLY.len());
        assert_eq!(totals["upstream_upload_bytes"], UPLOAD.len());
        assert_eq!(totals["client_sent_bytes"], UPLOAD.len());
        assert_eq!(totals["logical_requests"], 1);
        assert_eq!(totals["requests"], 1);
        assert_eq!(totals["tunnel_upload_bytes"], 0);
        assert_eq!(totals["tunnel_download_bytes"], 0);

        timeout(LIMIT, async {
            loop {
                let line = proxy.lines.next_line().await.unwrap().unwrap();
                assert_private(line.as_bytes());
                let Ok(doc) = serde_json::from_str::<Value>(&line) else {
                    continue;
                };
                if doc["event"] != "proxy_stats" || doc["upstream_bytes"] == 0 {
                    continue;
                }
                assert_eq!(doc["phase"], "running");
                assert_eq!(doc["upstream_bytes"], REPLY.len());
                assert_eq!(doc["requests"], 1);
                for key in [
                    "probe_bytes",
                    "retries",
                    "rate_limits",
                    "cache_hit_bytes",
                    "cache_write_bytes",
                    "shared_bytes",
                ] {
                    assert_eq!(doc[key], 0, "{key}: {doc}");
                }
                break;
            }
        })
        .await
        .unwrap();

        proxy.stop().await;
        assert_eq!(stats.totals("total").await, totals);
        assert!(stats.database().is_file());
        if mode == "detailed" {
            let domains = stats.query("domains").await.to_string();
            assert!(domains.contains("127.0.0.1"), "{domains}");
            for kind in ["history", "errors", "acceleration"] {
                assert_private(stats.query(kind).await.to_string().as_bytes());
            }
            for format in ["json", "csv"] {
                let export = stats
                    .run(&["stats", "export", "--format", format])
                    .await
                    .stdout;
                assert!(!export.is_empty());
                assert_private(&export);
                if format == "json" {
                    serde_json::from_slice::<Value>(&export).unwrap();
                }
            }
            assert_private(&fs::read(stats.database()).unwrap());
        }
    }
}

#[tokio::test]
async fn opaque_connect_payload_is_counted_only_as_tunnel_traffic() {
    let stats = Sandbox::new("basic", true, "");
    let proxy = stats.start(None, false).await;
    let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target = peer.local_addr().unwrap();
    let early = b"buffered\x00\xff";
    let later = b"later application bytes";
    timeout(LIMIT, async {
        let mut tunnel = send(
            proxy.listen,
            &format!("CONNECT {target} HTTP/1.1\r\nHost: {target}\r\n\r\n"),
            early,
        )
        .await;
        let (mut origin, _) = peer.accept().await.unwrap();
        tunnel.get_mut().write_all(later).await.unwrap();
        let mut received = vec![0; early.len() + later.len()];
        origin.read_exact(&mut received).await.unwrap();
        assert_eq!(received, [early.as_slice(), later.as_slice()].concat());
        origin.write_all(REPLY).await.unwrap();
        let mut response = vec![0; REPLY.len()];
        tunnel.read_exact(&mut response).await.unwrap();
        assert_eq!(response, REPLY);

        tunnel.get_mut().shutdown().await.unwrap();
        origin.shutdown().await.unwrap();
        assert_eq!(tunnel.read(&mut [0; 1]).await.unwrap(), 0);
        assert_eq!(origin.read(&mut [0; 1]).await.unwrap(), 0);
    })
    .await
    .unwrap();

    let totals = stats
        .wait_total("tunnel_download_bytes", REPLY.len() as u64)
        .await;
    assert_eq!(totals["tunnels"], 1);
    assert_eq!(totals["tunnel_upload_bytes"], early.len() + later.len());
    assert_eq!(totals["tunnel_download_bytes"], REPLY.len());
    for key in [
        "upstream_bytes",
        "upstream_upload_bytes",
        "client_received_bytes",
        "client_sent_bytes",
        "stream_bytes",
        "segment_bytes",
        "probe_bytes",
        "retry_bytes",
    ] {
        assert_eq!(totals[key], 0, "{key}: {totals}");
    }
    proxy.stop().await;
}

async fn fetch(proxy: &Server, origin: &Origin) {
    let host = origin.url.parse::<http::Uri>().unwrap();
    let host = host.authority().unwrap();
    let request = format!(
        "GET {} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n",
        origin.url
    );
    let mut body = vec![];
    timeout(LIMIT, async {
        send(proxy.listen, &request, b"")
            .await
            .read_to_end(&mut body)
            .await
            .unwrap();
    })
    .await
    .expect("GET timed out");
    assert_eq!(body, content(FILE_LEN));
}

async fn check_snapshots(stats: &Sandbox, servers: [&Server; 2]) {
    let deadline = Instant::now() + LIMIT;
    loop {
        let live = stats.query("live").await;
        let snapshots = live.as_array().expect("live snapshots must be an array");
        if snapshots.len() == servers.len()
            && snapshots
                .iter()
                .all(|s| s["metrics"]["client_received_bytes"] == FILE_LEN)
        {
            for server in servers {
                let snapshot = snapshots
                    .iter()
                    .find(|s| s["pid"] == server.child.id().unwrap())
                    .unwrap();
                assert_eq!(snapshot["listen"], server.listen.to_string());
                assert_metrics(&snapshot["metrics"]);
                for key in ["active_connections", "active_tasks"] {
                    assert!(snapshot[key].as_u64().is_some(), "{snapshot}");
                }
                for key in ["trend", "storage"] {
                    assert!(snapshot.get(key).is_some(), "{snapshot}");
                }
            }
            assert_eq!(
                stats.query("session").await.as_array().unwrap().len(),
                servers.len()
            );
            return;
        }
        assert!(
            Instant::now() < deadline,
            "waiting for both live processes: {live}"
        );
        sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test]
async fn concurrent_writers_persist_and_clear_is_scoped_to_dates_and_directory() {
    let stats = Sandbox::new("detailed", false, "");
    let other = Sandbox::new("detailed", true, "exclude_domains=['127.0.0.1']");
    let origin = Origin::start(FILE_LEN, Fault::None).await;
    let first = stats.start(None, false).await;
    let second = stats.start(None, false).await;
    let empty_domains = other.query("domains").await;
    let isolated = other.start(None, false).await;
    tokio::join!(
        fetch(&first, &origin),
        fetch(&second, &origin),
        fetch(&isolated, &origin)
    );
    check_snapshots(&stats, [&first, &second]).await;

    let status = stats.query("status").await;
    assert_eq!(status["online"], true, "{status}");
    assert_eq!(status["configured_mode"], "detailed");
    assert_eq!(status["instances"].as_array().unwrap().len(), 2, "{status}");
    assert!(status["version"].is_string(), "{status}");
    let totals = stats
        .wait_total("client_received_bytes", 2 * FILE_LEN as u64)
        .await;
    assert_eq!(totals["upstream_bytes"], 2 * FILE_LEN);
    assert_eq!(totals["requests"], 2);
    first.stop().await;
    let isolated_totals = other
        .wait_total("client_received_bytes", FILE_LEN as u64)
        .await;
    isolated.stop().await;

    assert_eq!(stats.totals("total").await, totals);
    stats.totals("today").await;
    assert_eq!(
        other.query("domains").await,
        empty_domains,
        "excluded host was recorded"
    );

    stats
        .run(&[
            "stats",
            "clear",
            "--yes",
            "--from",
            "2000-01-01",
            "--to",
            "2000-01-02",
        ])
        .await;
    assert_eq!(stats.totals("total").await, totals);
    let today = time::OffsetDateTime::now_utc().date();
    let from = today.previous_day().unwrap().to_string();
    let to = today.next_day().unwrap().to_string();
    stats
        .run(&["stats", "clear", "--yes", "--from", &from, "--to", &to])
        .await;
    second.stop().await;
    assert_eq!(stats.query("status").await["online"], false);
    assert_eq!(stats.totals("total").await["client_received_bytes"], 0);
    assert_eq!(other.totals("total").await, isolated_totals);
    stats.run(&["stats", "clear", "--yes"]).await;
}

#[tokio::test]
async fn unusable_database_does_not_interrupt_forwarding() {
    let stats = Sandbox::new("basic", true, "");
    let origin = Origin::start(FILE_LEN, Fault::None).await;
    let initial = stats.start(None, false).await;
    fetch(&initial, &origin).await;
    stats
        .wait_total("client_received_bytes", FILE_LEN as u64)
        .await;
    initial.stop().await;

    for suffix in ["wal", "shm"] {
        let path = stats.directory.join(format!("traffic.sqlite3-{suffix}"));
        if let Err(error) = fs::remove_file(path) {
            assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
        }
    }
    fs::write(stats.database(), [0xff; 4096]).unwrap();
    let proxy = stats.start(None, false).await;
    let status = stats.query("status").await;
    assert_eq!(status["database"]["state"], "unavailable", "{status}");
    fetch(&proxy, &origin).await;
    sleep(Duration::from_millis(1250)).await;
    fetch(&proxy, &origin).await;
    proxy.stop().await;
}

#[tokio::test]
async fn proxy_counts_payload_downloads_separately_from_bodyless_requests() {
    for mode in ["basic", "detailed"] {
        assert_proxy_download_classification(mode).await;
    }
}

async fn assert_proxy_download_classification(mode: &str) {
    let stats = Sandbox::new(mode, true, "");
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream = format!("http://{}", origin.local_addr().unwrap());
    let proxy = stats.start(Some(&upstream), false).await;
    for (status, body) in [
        ("302 Found", b"".as_slice()),
        ("204 No Content", b"".as_slice()),
        ("205 Reset Content", b"".as_slice()),
        ("200 OK", REPLY),
    ] {
        timeout(LIMIT, async {
            let respond = async {
                let (upstream, _) = origin.accept().await.unwrap();
                let mut upstream = BufReader::new(upstream);
                assert!(read_headers(&mut upstream).await.starts_with("GET /file "));
                upstream.get_mut().write_all(
                    format!("HTTP/1.1 {status}\r\nLocation: /target\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len()).as_bytes(),
                ).await.unwrap();
                upstream.get_mut().write_all(body).await.unwrap();
            };
            let request = async {
                let mut client = TcpStream::connect(proxy.listen).await.unwrap();
                client.write_all(b"GET /file HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").await.unwrap();
                let mut reader = BufReader::new(client);
                assert!(read_headers(&mut reader).await.starts_with(&format!("HTTP/1.1 {status}")));
                let mut delivered = Vec::new();
                reader.read_to_end(&mut delivered).await.unwrap();
                assert_eq!(delivered, body);
            };
            tokio::join!(respond, request);
        }).await.unwrap();
    }
    let metrics = stats.wait_total("completed_tasks", 1).await;
    assert_eq!(metrics["logical_requests"], 4);
    assert_eq!(metrics["started_tasks"], 1);
    assert_eq!(metrics["client_received_bytes"], REPLY.len());
    assert_eq!(stats.query("acceleration").await["totals"]["tasks"], 1);
    let history = stats.query("history").await;
    let rows = history.as_array().unwrap();
    if mode == "detailed" {
        assert_eq!(rows.len(), 1, "{history}");
        assert_eq!(rows[0]["outcome"], "completed");
        assert_eq!(rows[0]["delivered_bytes"], REPLY.len());
    } else {
        assert!(rows.is_empty(), "{history}");
    }

    let rejected = stats
        .cli()
        .args(["stats", "clear", "--yes", "--limit", "1"])
        .output()
        .await
        .unwrap();
    assert!(!rejected.status.success());
    assert_eq!(stats.totals("total").await["logical_requests"], 4);
    proxy.stop().await;
}

#[tokio::test]
async fn record_pressure_flushes_before_the_periodic_deadline() {
    let stats = Sandbox::new("basic", true, "");
    let config = stats.root.path().join("service.toml");
    let contents = fs::read_to_string(&config)
        .unwrap()
        .replace("flush_secs=1", "flush_secs=60");
    fs::write(config, contents).unwrap();

    let origin = Origin::start(FILE_LEN, Fault::None).await;
    let proxy = stats.start(None, false).await;
    for _ in 0..512 {
        fetch(&proxy, &origin).await;
    }
    let totals = stats.wait_total("completed_tasks", 512).await;
    assert_eq!(totals["dropped_records"], 0);
    assert_eq!(stats.query("acceleration").await["totals"]["tasks"], 512);
    proxy.stop().await;
}

#[tokio::test]
async fn long_direct_download_is_discoverable_until_it_finishes() {
    let stats = Sandbox::new("detailed", true, "");
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/file.bin", origin.local_addr().unwrap());
    let mut command = stats.cli();
    let mut download = command
        .args(["--no-accelerate", "download", &url, "-o", "file.bin"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    timeout(LIMIT, async {
        let (socket, _) = origin.accept().await.unwrap();
        let mut upstream = BufReader::new(socket);
        assert!(
            read_headers(&mut upstream)
                .await
                .starts_with("GET /file.bin ")
        );
        upstream
            .get_mut()
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\na")
            .await
            .unwrap();
        loop {
            let instances = stats.query("live").await;
            if let Some(instance) = instances.as_array().unwrap().first() {
                assert_eq!(instance["entry"], "download");
                assert!(instance["listen"].is_null());
                assert_eq!(instance["active_tasks"], 1);
                break;
            }
            sleep(Duration::from_millis(100)).await;
        }
        let lock = rusqlite::Connection::open(stats.database()).unwrap();
        lock.busy_timeout(Duration::from_secs(2)).unwrap();
        lock.execute_batch("BEGIN IMMEDIATE").unwrap();
        upstream.get_mut().write_all(b"b").await.unwrap();
        drop(upstream);
        loop {
            let instances = stats.query("live").await;
            assert!(download.try_wait().unwrap().is_none());
            if instances.as_array().unwrap().is_empty() {
                break;
            }
            sleep(Duration::from_millis(25)).await;
        }
        lock.execute_batch("ROLLBACK").unwrap();
        assert!(download.wait().await.unwrap().success());
    })
    .await
    .unwrap();
    assert_eq!(fs::read(stats.root.path().join("file.bin")).unwrap(), b"ab");
    assert_eq!(stats.totals("total").await["completed_tasks"], 1);
    assert!(stats.query("live").await.as_array().unwrap().is_empty());
}

#[tokio::test]
async fn statistics_localize_display_and_preserve_machine_output_and_clear_protection() {
    let stats = Sandbox::new("detailed", true, "");
    let origin = Origin::start(FILE_LEN, Fault::None).await;
    let proxy = stats.start(None, false).await;
    fetch(&proxy, &origin).await;
    stats.wait_total("completed_tasks", 1).await;
    proxy.stop().await;

    for (args, english, chinese) in [
        (&["stats", "total"][..], "completed tasks", "已完成任务数"),
        (&["stats", "history"], "Completed", "已完成"),
        (&["stats", "domains"], "requests", "次请求"),
        (
            &["stats", "errors"],
            "No matching records",
            "没有匹配的记录",
        ),
        (
            &["stats", "live"],
            "No online BKMSD monitor",
            "没有在线的 BKMSD 监控实例",
        ),
        (
            &["stats", "acceleration"],
            "Observed outcomes",
            "观测到的结果",
        ),
        (&["status"], "Database ready", "数据库就绪"),
    ] {
        for (language, expected) in [("en", english), ("zh", chinese)] {
            let mut localized = vec!["--lang", language];
            localized.extend_from_slice(args);
            let output = stats.run(&localized).await;
            let stdout = String::from_utf8(output.stdout).unwrap();
            assert!(stdout.contains(expected), "{args:?}, {language}: {stdout}");
            assert!(output.stderr.is_empty(), "{args:?}, {language}");
        }
        let mut machine = args.to_vec();
        machine.push("--json");
        let mut chinese = vec!["--lang", "zh"];
        chinese.extend_from_slice(&machine);
        assert_eq!(
            stats.run(&machine).await.stdout,
            stats.run(&chinese).await.stdout
        );
    }

    for format in ["csv", "json"] {
        let args = [
            "stats",
            "export",
            "--dataset",
            "history",
            "--format",
            format,
        ];
        let english = stats.run(&args).await.stdout;
        let mut chinese = vec!["--lang", "zh"];
        chinese.extend(args);
        assert!(!english.is_empty());
        assert_eq!(english, stats.run(&chinese).await.stdout);
    }

    for (language, expected) in [("en", "confirmation required"), ("zh", "需要确认")] {
        for extra in [None, Some("--json")] {
            let result = stats
                .cli()
                .args(["--lang", language, "stats", "clear"])
                .args(extra)
                .stdin(Stdio::null())
                .output()
                .await
                .unwrap();
            assert_eq!(result.status.code(), Some(1));
            assert!(result.stdout.is_empty());
            let stderr = String::from_utf8(result.stderr).unwrap();
            assert!(stderr.contains(expected), "{stderr}");
        }
    }
    assert_eq!(stats.totals("total").await["completed_tasks"], 1);
    let cleared = stats
        .run(&["--lang", "zh", "stats", "clear", "--yes"])
        .await;
    assert_eq!(
        String::from_utf8(cleared.stdout).unwrap().trim_end(),
        "已清理统计数据"
    );
    assert!(cleared.stderr.is_empty());
    assert_eq!(stats.totals("total").await["completed_tasks"], 0);
}

#[tokio::test]
async fn doctor_localizes_display_and_keeps_english_json_and_redaction() {
    let stats = Sandbox::new("basic", true, "");
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let listen = listener.local_addr().unwrap();
    let config = stats.root.path().join("service.toml");
    let settings = fs::read_to_string(&config).unwrap();
    fs::write(
        config,
        format!("{settings}\n[forward]\nlisten='{listen}'\nca_dir='stats-private-ca'\n"),
    )
    .unwrap();
    fs::write(
        stats.root.path().join(".npmrc"),
        "proxy=http://stats-private-user:stats-private-password@localhost:123\n",
    )
    .unwrap();

    let mut documents = Vec::new();
    for (language, expected_message, expected_error) in [
        (
            "en",
            "Invalid endpoint supplied via --http-url.",
            "doctor found failed checks",
        ),
        (
            "zh",
            "通过 --http-url 提供的端点无效。",
            "诊断发现未通过的检查",
        ),
    ] {
        for json in [false, true] {
            let result = timeout(
                LIMIT,
                stats
                    .cli()
                    .env("http_proxy", "")
                    .env("https_proxy", "")
                    .env("npm_config_proxy", "")
                    .env("npm_config_https_proxy", "")
                    .env(
                        "npm_config_userconfig",
                        stats.root.path().join("missing-user-config"),
                    )
                    .env(
                        "npm_config_globalconfig",
                        stats.root.path().join("missing-global-config"),
                    )
                    .args([
                        "--lang",
                        language,
                        "doctor",
                        "--online",
                        "--http-url",
                        "http://example.invalid/stats-private-endpoint?q=x",
                        "--https-url",
                        "https://example.invalid/stats-private-endpoint#fragment",
                    ])
                    .args(json.then_some("--json"))
                    .output(),
            )
            .await
            .expect("doctor timed out")
            .unwrap();
            assert_eq!(result.status.code(), Some(1));
            assert_private(&result.stdout);
            assert_private(&result.stderr);
            let stderr = String::from_utf8(result.stderr).unwrap();
            assert!(stderr.contains(expected_error), "{stderr}");
            if json {
                let mut doc: Value = serde_json::from_slice(&result.stdout).unwrap();
                assert_eq!(doc["schema_version"], 1);
                assert_eq!(doc["kind"], "doctor");
                assert_eq!(doc["data"]["online"], true);
                let checks = doc["data"]["checks"].as_array_mut().unwrap();
                assert!(checks.contains(&serde_json::json!({
                    "id": "http_forwarding", "status": "fail",
                    "message": "Invalid endpoint supplied via --http-url.",
                    "suggestion": "Use an absolute URL with the requested scheme and omit authentication, queries and fragments."
                })));
                assert!(checks.contains(&serde_json::json!({
                    "id": "npm_proxy", "status": "warn",
                    "message": "project npm config proxy differs from the listener or needs authentication.",
                    "suggestion": "Use the plain HTTP BKMSD loopback address if desired."
                })));
                for check in checks {
                    if check["id"] == "stats_disk_space" {
                        let value = check["message"]
                            .as_str()
                            .unwrap()
                            .strip_suffix(" MiB available for statistics.")
                            .unwrap();
                        assert!(value.parse::<f64>().is_ok(), "{check}");
                        check["message"] = Value::Null;
                    }
                }
                documents.push(doc);
            } else {
                let stdout = String::from_utf8(result.stdout).unwrap();
                assert!(stdout.contains(expected_message), "{stdout}");
            }
        }
    }
    assert_eq!(documents[0], documents[1]);
}
