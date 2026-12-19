use std::{
    env, fs,
    io::{self, Read},
    net::SocketAddr,
    path::{Path, PathBuf},
    time::Duration,
};

use anyhow::{Result, bail};
use serde::Serialize;
use time::OffsetDateTime;
use tokio::{net::TcpStream, time::timeout};
use url::Url;

use super::{cli, config::Settings, ipc, model::Entry, paths};

mod online;

#[derive(clap::Args)]
pub struct Options {
    /// Emit a versioned JSON report.
    #[arg(long)]
    json: bool,
    /// Perform bounded HTTP, HTTPS and Range probes through the local forward proxy.
    #[arg(long)]
    online: bool,
    /// Use this HTTP endpoint for the HEAD probe.
    #[arg(long, requires = "online")]
    http_url: Option<String>,
    /// Use this HTTPS endpoint for the one-byte Range probe.
    #[arg(long, requires = "online")]
    https_url: Option<String>,
}

#[derive(Clone, Copy, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Status {
    Ok,
    Warn,
    Fail,
    Skipped,
}

#[derive(Serialize)]
struct Check {
    id: &'static str,
    status: Status,
    message: String,
    suggestion: Option<&'static str>,
}

impl Check {
    fn new(id: &'static str, status: Status, message: impl Into<String>) -> Self {
        Self {
            id,
            status,
            message: message.into(),
            suggestion: None,
        }
    }

    fn suggest(mut self, suggestion: &'static str) -> Self {
        self.suggestion = matches!(self.status, Status::Warn | Status::Fail).then_some(suggestion);
        self
    }
}

const DEFAULT_LISTEN: SocketAddr = SocketAddr::V4(std::net::SocketAddrV4::new(
    std::net::Ipv4Addr::LOCALHOST,
    8899,
));
const LOCAL_DEADLINE: Duration = Duration::from_secs(2);

pub async fn run(
    options: Options,
    settings: Settings,
    configured_listen: Option<SocketAddr>,
    ca_dir: Option<PathBuf>,
) -> Result<()> {
    let config_ok = configured_listen.is_none_or(|addr| addr.ip().is_loopback());
    let (status, message) = if config_ok {
        (
            Status::Ok,
            "Configuration loaded and forward listen address is valid.",
        )
    } else {
        (Status::Fail, "Forward listen address is outside loopback.")
    };
    let mut checks = vec![
        Check::new("configuration", status, message)
            .suggest("Set forward.listen to a loopback address such as 127.0.0.1:8899."),
    ];
    let (storage, ca) = tokio::join!(
        tokio::task::spawn_blocking(move || storage_checks(&settings)),
        tokio::task::spawn_blocking(move || ca_checks(ca_dir)),
    );
    let (registry, storage) = storage?;
    checks.extend(storage);
    checks.extend(ca?);
    let reported = service_checks(registry.as_deref(), &mut checks).await;
    let listen = if let Some(configured) = configured_listen {
        if configured.port() == 0 {
            let mut candidates = reported
                .iter()
                .copied()
                .filter(|listen| listen.ip() == configured.ip());
            candidates
                .next()
                .filter(|_| candidates.next().is_none())
                .unwrap_or(configured)
        } else {
            configured
        }
    } else {
        reported
            .iter()
            .copied()
            .find(|listener| *listener == DEFAULT_LISTEN)
            .or_else(|| reported.first().copied())
            .unwrap_or(DEFAULT_LISTEN)
    };
    let (listener_check, reachable) = listener_check(listen, config_ok, &reported).await;
    checks.push(listener_check);
    checks.extend(npm_checks(listen));
    if options.online && reachable {
        checks.extend(
            online::run(
                listen,
                options.http_url.as_deref(),
                options.https_url.as_deref(),
            )
            .await,
        );
    } else {
        let message = if options.online {
            "The local forward proxy is unreachable."
        } else {
            "Use --online to enable this probe."
        };
        for id in ["http_forwarding", "https_forwarding", "range"] {
            checks.push(Check::new(id, Status::Skipped, message));
        }
    }

    let failed = checks.iter().any(|check| check.status == Status::Fail);
    if options.json {
        cli::output_json(
            "doctor",
            serde_json::json!({ "online": options.online, "checks": checks }),
        )?;
    } else {
        for check in checks {
            let status = match check.status {
                Status::Ok => "OK",
                Status::Warn => "WARN",
                Status::Fail => "FAIL",
                Status::Skipped => "SKIP",
            };
            println!("[{status}] {}  {}", check.id, check.message);
            if let Some(suggestion) = check.suggestion {
                println!("  {suggestion}");
            }
        }
    }
    if failed {
        bail!("doctor found failed checks");
    }
    Ok(())
}

async fn service_checks(root: Option<&Path>, checks: &mut Vec<Check>) -> Vec<SocketAddr> {
    let Some(root) = root else {
        checks.push(Check::new(
            "ipc",
            Status::Skipped,
            "The statistics directory is unavailable.",
        ));
        return Vec::new();
    };
    let Ok(discovery) = timeout(LOCAL_DEADLINE * 2, ipc::discover_read_only(root)).await else {
        checks.push(
            Check::new("ipc", Status::Warn, "IPC discovery timed out.")
                .suggest("Check that BKMSD and the stats directory are responsive."),
        );
        return Vec::new();
    };
    let count = discovery.snapshots.len();
    let issues = discovery.issues.len();
    let detail = discovery
        .issues
        .first()
        .map(|issue| format!(" First issue: {issue:?}."))
        .unwrap_or_default();
    let status = if count > 0 && issues == 0 {
        Status::Ok
    } else {
        Status::Warn
    };
    let message =
        format!("{count} BKMSD process(es) confirmed over IPC, {issues} issue(s).{detail}");
    let mut listeners: Vec<_> = discovery
        .snapshots
        .into_iter()
        .filter(|s| matches!(s.entry, Entry::Forward | Entry::Https))
        .filter_map(|s| s.listen)
        .filter(|addr| addr.ip().is_loopback() && addr.port() != 0)
        .collect();
    listeners.sort_unstable();
    listeners.dedup();
    checks.push(
        Check::new("ipc", status, message)
            .suggest("Check the BKMSD service logs and statistics directory."),
    );
    listeners
}

async fn listener_check(
    listen: SocketAddr,
    config_ok: bool,
    reported: &[SocketAddr],
) -> (Check, bool) {
    let reachable = config_ok
        && matches!(
            timeout(LOCAL_DEADLINE, TcpStream::connect(listen)).await,
            Ok(Ok(_))
        );
    let (status, message) = if !config_ok {
        (Status::Skipped, "Loopback address required.".into())
    } else if !reachable {
        (Status::Fail, format!("TCP connection to {listen} failed."))
    } else if reported.contains(&listen) {
        (Status::Ok, format!("BKMSD accepts TCP at {listen}."))
    } else {
        (
            Status::Warn,
            format!("{listen} accepts TCP connections. BKMSD did not report it over IPC."),
        )
    };
    let check = Check::new("proxy_listener", status, message)
        .suggest("Verify the address and start bkmsd forward if needed.");
    (check, reachable)
}

fn storage_checks(settings: &Settings) -> (Option<PathBuf>, Vec<Check>) {
    use Status::{Fail, Ok as Pass, Warn};
    let Ok(root) = paths::root(settings) else {
        let check = Check::new("stats_directory", Fail, "Cannot resolve directory.")
            .suggest("Check the stats directory setting and the user data directory.");
        return (None, vec![check]);
    };
    let directory = paths::prepare_dir(&root, false);
    let (status, message) = match directory {
        Ok(true) if crate::forward::ca::can_create(&root, false).is_ok() => {
            (Pass, "Directory is private and writable.")
        }
        Ok(true) => (Fail, "Directory is private but cannot be written."),
        Ok(false) => (Warn, "Directory has not been created."),
        Err(_) => (Fail, "Directory is inaccessible or has unsafe permissions."),
    };
    let ready = matches!(directory, Ok(true));
    let mut checks = vec![
        Check::new("stats_directory", status, message)
            .suggest("Choose a user-owned private directory writable by BKMSD."),
    ];
    let db = ready.then(|| cli::database_info(&root));
    let check = if let Some(db) = db {
        let status = match db.state {
            "ready" => Pass,
            "absent" => Warn,
            _ => Fail,
        };
        let message = format!("SQLite {} ({} bytes).", db.state, db.bytes);
        Check::new("stats_database", status, message)
            .suggest("Retry if SQLite is busy, then check BKMSD logs and database permissions.")
    } else {
        Check::new(
            "stats_database",
            Status::Skipped,
            "Stats directory unavailable.",
        )
    };
    checks.push(check);
    let space = root
        .ancestors()
        .find(|path| path.is_dir())
        .and_then(|path| fs4::available_space(path).ok());
    let status = match space {
        Some(0) => Fail,
        Some(bytes) if bytes >= (16 << 20) => Pass,
        _ => Warn,
    };
    let message = match space {
        Some(bytes) => format!(
            "{:.1} MiB available for statistics.",
            bytes as f64 / 1_048_576.0
        ),
        None => "Available space could not be determined.".into(),
    };
    checks.push(
        Check::new("stats_disk_space", status, message)
            .suggest("Check the volume quota or free space on the statistics filesystem."),
    );
    (ready.then_some(root), checks)
}

fn ca_checks(custom: Option<PathBuf>) -> Vec<Check> {
    use crate::forward::{ca, trust};
    use Status::{Fail, Ok as Pass, Skipped, Warn};
    use sha2::{Digest, Sha256};
    use tokio_rustls::rustls::pki_types::{CertificateDer, pem::PemObject};

    let automatic = custom.is_none();
    let Ok(dir) = custom.map(Ok).unwrap_or_else(trust::directory) else {
        return vec![
            Check::new(
                "ca_certificate",
                Warn,
                "Cannot resolve default CA directory.",
            )
            .suggest("Check the user data directory or configure forward.ca_dir."),
        ];
    };
    let key = dir.join("ca.key");
    let key_missing =
        matches!(key.symlink_metadata(), Err(err) if err.kind() == io::ErrorKind::NotFound);
    let saved = automatic.then(|| read_small(&dir.join("trust-state"), false));
    let unmanaged = automatic
        && match saved.as_ref().map(|value| value.as_deref()) {
            Some(Ok(b"off")) => true,
            Some(Err(err)) => err.kind() == io::ErrorKind::NotFound,
            _ => false,
        };
    let cert = read_small(&dir.join("ca.pem"), false)
        .and_then(|bytes| CertificateDer::from_pem_slice(&bytes).map_err(io::Error::other));
    let missing = matches!(&cert, Err(err) if err.kind() == io::ErrorKind::NotFound);
    let no_pair = unmanaged && missing && key_missing;
    let scope = if automatic { "Default CA" } else { "Custom CA" };
    let usable =
        !key_missing && cert.is_ok() && ca::LocalCa::open(&dir, true).is_ok_and(|ca| ca.is_some());
    let (status, message) = if no_pair {
        (Skipped, "has no private key.")
    } else if key_missing {
        (Fail, "private key is missing.")
    } else if usable
        || ca::private(&dir, true)
            .and_then(|_| ca::private(&key, false))
            .is_ok()
    {
        (
            Pass,
            "directory and private key passed the permission checks.",
        )
    } else {
        (
            Fail,
            "directory or private key has unsafe permissions or is inaccessible.",
        )
    };
    let mut checks = vec![
        Check::new("ca_key_permissions", status, format!("{scope} {message}"))
            .suggest("Check ownership and use private permissions for the CA directory and key."),
    ];
    let cert_check = match &cert {
        Ok(cert) => certificate_check(scope, cert, usable),
        Err(_) if no_pair => Check::new(
            "ca_certificate",
            Warn,
            format!("{scope} is not configured."),
        ),
        Err(_) => Check::new("ca_certificate", Fail, format!("{scope} cannot be read.")),
    };
    checks.push(
        cert_check.suggest("Check the system clock, then restore or renew the intended CA pair."),
    );
    let (status, message) = match cert.as_ref().map(trust::trusted) {
        Ok(Ok(true)) => (Pass, "is present in native TLS roots."),
        Ok(Ok(false)) => (Warn, "is absent from native TLS roots."),
        Ok(Err(_)) => (Warn, "could not be checked against native TLS roots."),
        Err(_) => (Skipped, "trust check requires a certificate."),
    };
    let trust_hint = if automatic {
        "Run bkmsd ca install to configure default CA trust if HTTPS inspection is intended."
    } else {
        "Configure the intended client to trust the custom certificate if HTTPS inspection is intended."
    };
    checks.push(Check::new("ca_trust", status, format!("{scope} {message}")).suggest(trust_hint));
    if let Some(saved) = saved {
        let (status, message) = match saved.as_deref() {
            Ok(b"off") => (Pass, "Automatic HTTPS inspection is disabled."),
            Ok(state)
                if cert.is_ok_and(|cert| {
                    format!("{:x}", Sha256::digest(cert.as_ref())).as_bytes() == state
                }) =>
            {
                (Pass, "The saved default CA matches the certificate.")
            }
            Ok(state) if state.starts_with(b"pending-") => {
                (Fail, "A managed CA trust change is pending.")
            }
            Ok(_) => (Fail, "The saved default CA selection cannot be verified."),
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                (Skipped, "No default CA selection is saved.")
            }
            Err(_) => (Fail, "Saved default CA selection could not be read."),
        };
        checks
            .push(Check::new("ca_automatic", status, message).suggest(
                "Restore the saved CA pair or retry bkmsd ca install or bkmsd ca remove.",
            ));
    }
    checks
}

pub fn ca_summary(custom: Option<PathBuf>) -> Vec<(String, String)> {
    ca_checks(custom)
        .into_iter()
        .filter_map(|check| {
            let label = match check.id {
                "ca_certificate" => "Certificate",
                "ca_trust" => "CA trust",
                "ca_key_permissions" => "CA key permissions",
                _ => return None,
            };
            Some((label.to_owned(), check.message))
        })
        .collect()
}

fn certificate_check(scope: &str, der: &[u8], usable: bool) -> Check {
    let (status, message) = if let Ok((_, cert)) = x509_parser::parse_x509_certificate(der) {
        let now = OffsetDateTime::now_utc();
        let start = cert.validity().not_before.to_datetime();
        let end = cert.validity().not_after.to_datetime();
        if now < start || now >= end {
            (
                Status::Fail,
                format!("{scope} is outside its validity period ({start} to {end})."),
            )
        } else if !usable {
            (
                Status::Fail,
                format!("{scope} and key cannot be loaded as a TLS signing pair."),
            )
        } else {
            let status = if end - now < time::Duration::days(30) {
                Status::Warn
            } else {
                Status::Ok
            };
            (status, format!("{scope} expires at {end}."))
        }
    } else {
        (Status::Fail, format!("{scope} certificate is malformed."))
    };
    Check::new("ca_certificate", status, message)
}

fn npm_checks(listen: SocketAddr) -> Vec<Check> {
    let mut checks = Vec::new();
    for key in [
        "http_proxy",
        "https_proxy",
        "npm_config_proxy",
        "npm_config_https_proxy",
    ] {
        if let Some(value) = npm_env(key).and_then(|value| value.into_string().ok()) {
            checks.extend(proxy_check(listen, "environment", key, &value));
        }
    }
    let user = npm_env("npm_config_userconfig")
        .map(PathBuf::from)
        .or_else(|| env::home_dir().map(|home| home.join(".npmrc")));
    let project = env::current_dir().ok().map(|path| path.join(".npmrc"));
    let global = npm_env("npm_config_globalconfig").map(PathBuf::from);
    for (source, path) in [
        ("project npm config", project),
        ("user npm config", user),
        ("global npm config", global),
    ] {
        let Some(path) = path else {
            continue;
        };
        match read_small(&path, true)
            .and_then(|bytes| String::from_utf8(bytes).map_err(io::Error::other))
        {
            Ok(config) => checks.extend(config.lines().filter_map(|line| {
                let (key, value) = line.split_once('=')?;
                let key = ["proxy", "https-proxy"]
                    .into_iter()
                    .find(|k| k.eq_ignore_ascii_case(key.trim()))?;
                proxy_check(listen, source, key, value)
            })),
            Err(err) if err.kind() == io::ErrorKind::NotFound => {}
            Err(_) => checks.push(
                Check::new("npm_proxy", Status::Warn, format!("Cannot read {source}."))
                    .suggest("Check the npm configuration file and its permissions."),
            ),
        }
    }
    if checks.is_empty() {
        checks.push(
            Check::new("npm_proxy", Status::Warn, "No npm proxy settings found.").suggest(
                "Configure npm proxy and https-proxy to use the BKMSD listener if desired.",
            ),
        );
    }
    checks
}

fn npm_env(key: &str) -> Option<std::ffi::OsString> {
    env::var_os(key).or_else(|| env::var_os(key.to_ascii_uppercase()))
}

fn proxy_check(listen: SocketAddr, source: &str, key: &str, value: &str) -> Option<Check> {
    let value = value.trim().trim_matches(['\'', '"']);
    if value.is_empty() || value.eq_ignore_ascii_case("null") || value.eq_ignore_ascii_case("false")
    {
        return None;
    }
    let matches = Url::parse(value).ok().is_some_and(|url| {
        url.scheme() == "http"
            && url.port_or_known_default() == Some(listen.port())
            && url.host_str().is_some_and(|host| {
                host.eq_ignore_ascii_case("localhost")
                    || host.trim_matches(['[', ']']).parse().ok() == Some(listen.ip())
            })
            && url.username().is_empty()
            && url.password().is_none()
    });
    let (status, detail) = if matches {
        (Status::Ok, "matches the listener")
    } else {
        (
            Status::Warn,
            "differs from the listener or needs authentication",
        )
    };
    Some(
        Check::new("npm_proxy", status, format!("{source} {key} {detail}."))
            .suggest("Use the plain HTTP BKMSD loopback address if desired."),
    )
}

fn read_small(path: &Path, allow_symlinks: bool) -> io::Result<Vec<u8>> {
    const MAX: u64 = 256 * 1024;
    let metadata = if allow_symlinks {
        path.metadata()?
    } else {
        path.symlink_metadata()?
    };
    if !metadata.is_file() || metadata.len() > MAX {
        return Err(io::Error::other("expected a small regular file"));
    }
    let mut bytes = Vec::new();
    fs::File::open(path)?
        .take(MAX + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() as u64 > MAX {
        return Err(io::Error::other("file exceeds size limit"));
    }
    Ok(bytes)
}
