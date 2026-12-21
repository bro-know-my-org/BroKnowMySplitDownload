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

use crate::i18n::{I18n, Language};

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

struct Check {
    id: &'static str,
    status: Status,
    message: Message,
    suggestion: Option<&'static str>,
}

impl Check {
    fn new(id: &'static str, status: Status, message: impl Into<Message>) -> Self {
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

    fn label(&self, i18n: I18n) -> &'static str {
        i18n.text(match self.id {
            "configuration" => "doctor.check.configuration",
            "ipc" => "doctor.check.ipc",
            "proxy_listener" => "doctor.check.proxy_listener",
            "stats_directory" => "doctor.check.stats_directory",
            "stats_database" => "doctor.check.stats_database",
            "stats_disk_space" => "doctor.check.stats_disk_space",
            "ca_certificate" => "doctor.check.ca_certificate",
            "ca_key_permissions" => "doctor.check.ca_key_permissions",
            "ca_trust" => "doctor.check.ca_trust",
            "ca_automatic" => "doctor.check.ca_automatic",
            "npm_proxy" => "doctor.check.npm_proxy",
            "http_forwarding" => "doctor.check.http_forwarding",
            "https_forwarding" => "doctor.check.https_forwarding",
            "range" => "doctor.check.range",
            _ => return self.id,
        })
    }
}

#[derive(Clone, Debug)]
struct Message {
    key: &'static str,
    args: Vec<(&'static str, Argument)>,
}

#[derive(Clone, Debug)]
enum Argument {
    Value(String),
    Text(&'static str),
    Issue(ipc::DiscoveryIssue),
}

impl From<&'static str> for Message {
    fn from(key: &'static str) -> Self {
        Self {
            key,
            args: Vec::new(),
        }
    }
}

impl Message {
    fn with(mut self, name: &'static str, value: impl ToString) -> Self {
        self.args.push((name, Argument::Value(value.to_string())));
        self
    }

    fn with_text(mut self, name: &'static str, key: &'static str) -> Self {
        self.args.push((name, Argument::Text(key)));
        self
    }

    fn render(&self, i18n: I18n) -> String {
        use std::{borrow::Cow, fmt::Display};

        if self.args.is_empty() {
            return i18n.text(self.key).to_owned();
        }
        let rendered: Vec<_> = self
            .args
            .iter()
            .map(|(name, arg)| {
                let value = match arg {
                    Argument::Value(value) => Cow::Borrowed(value.as_str()),
                    Argument::Text(key) => Cow::Borrowed(i18n.text(key)),
                    Argument::Issue(issue) if i18n.language() == Language::En => {
                        Cow::Owned(format!("{issue:?}"))
                    }
                    Argument::Issue(issue) => Cow::Borrowed(cli::ipc_issue_label(*issue, i18n)),
                };
                (*name, value)
            })
            .collect();
        let args: Vec<_> = rendered
            .iter()
            .map(|(name, value)| (*name, value as &dyn Display))
            .collect();
        i18n.format(self.key, &args)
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
    i18n: I18n,
) -> Result<()> {
    let config_ok = configured_listen.is_none_or(|addr| addr.ip().is_loopback());
    let (status, message) = if config_ok {
        (Status::Ok, "doctor.configuration.valid")
    } else {
        (Status::Fail, "doctor.configuration.non_loopback")
    };
    let mut checks = vec![
        Check::new("configuration", status, message).suggest("doctor.configuration.suggestion"),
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
            "doctor.online.unreachable"
        } else {
            "doctor.online.disabled"
        };
        for id in ["http_forwarding", "https_forwarding", "range"] {
            checks.push(Check::new(id, Status::Skipped, message));
        }
    }

    let failed = checks.iter().any(|check| check.status == Status::Fail);
    if options.json {
        // The English messages and suggestions are part of the JSON report contract.
        let english = I18n::new(Language::En);
        let checks: Vec<_> = checks
            .iter()
            .map(|check| {
                serde_json::json!({
                    "id": check.id,
                    "status": check.status,
                    "message": check.message.render(english),
                    "suggestion": check.suggestion.map(|key| english.text(key)),
                })
            })
            .collect();
        cli::output_json(
            "doctor",
            serde_json::json!({ "online": options.online, "checks": checks }),
        )?;
    } else {
        for check in checks {
            let status = i18n.text(match check.status {
                Status::Ok => "doctor.status.ok",
                Status::Warn => "doctor.status.warn",
                Status::Fail => "doctor.status.fail",
                Status::Skipped => "doctor.status.skipped",
            });
            println!(
                "[{status}] {}  {}",
                check.label(i18n),
                check.message.render(i18n)
            );
            if let Some(suggestion) = check.suggestion {
                println!("  {}", i18n.text(suggestion));
            }
        }
    }
    if failed {
        bail!("{}", i18n.text("doctor.failed"));
    }
    Ok(())
}

async fn service_checks(root: Option<&Path>, checks: &mut Vec<Check>) -> Vec<SocketAddr> {
    let Some(root) = root else {
        checks.push(Check::new("ipc", Status::Skipped, "doctor.ipc.skipped"));
        return Vec::new();
    };
    let Ok(discovery) = timeout(LOCAL_DEADLINE * 2, ipc::discover_read_only(root)).await else {
        checks.push(
            Check::new("ipc", Status::Warn, "doctor.ipc.timeout")
                .suggest("doctor.ipc.timeout_suggestion"),
        );
        return Vec::new();
    };
    let count = discovery.snapshots.len();
    let issues = discovery.issues.len();
    let status = if count > 0 && issues == 0 {
        Status::Ok
    } else {
        Status::Warn
    };
    let first_issue = discovery.issues.first().copied();
    let key = if first_issue.is_some() {
        "doctor.ipc.summary_with_issue"
    } else {
        "doctor.ipc.summary"
    };
    let mut message = Message::from(key)
        .with("count", count)
        .with("issues", issues);
    if let Some(issue) = first_issue {
        message.args.push(("issue", Argument::Issue(issue)));
    }
    let mut listeners: Vec<_> = discovery
        .snapshots
        .into_iter()
        .filter(|s| matches!(s.entry, Entry::Forward | Entry::Https))
        .filter_map(|s| s.listen)
        .filter(|addr| addr.ip().is_loopback() && addr.port() != 0)
        .collect();
    listeners.sort_unstable();
    listeners.dedup();
    checks.push(Check::new("ipc", status, message).suggest("doctor.ipc.suggestion"));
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
        (Status::Skipped, Message::from("doctor.listener.skipped"))
    } else if !reachable {
        (
            Status::Fail,
            Message::from("doctor.listener.unreachable").with("listen", listen),
        )
    } else if reported.contains(&listen) {
        (
            Status::Ok,
            Message::from("doctor.listener.ready").with("listen", listen),
        )
    } else {
        (
            Status::Warn,
            Message::from("doctor.listener.unconfirmed").with("listen", listen),
        )
    };
    let check = Check::new("proxy_listener", status, message).suggest("doctor.listener.suggestion");
    (check, reachable)
}

fn storage_checks(settings: &Settings) -> (Option<PathBuf>, Vec<Check>) {
    use Status::{Fail, Ok as Pass, Warn};
    let Ok(root) = paths::root(settings, I18n::default()) else {
        let check = Check::new("stats_directory", Fail, "doctor.directory.unresolved")
            .suggest("doctor.directory.unresolved_suggestion");
        return (None, vec![check]);
    };
    let directory = paths::prepare_dir(&root, false, I18n::default());
    let (status, message) = match directory {
        Ok(true) if crate::forward::ca::can_create(&root, false).is_ok() => {
            (Pass, "doctor.directory.ready")
        }
        Ok(true) => (Fail, "doctor.directory.read_only"),
        Ok(false) => (Warn, "doctor.directory.absent"),
        Err(_) => (Fail, "doctor.directory.unavailable"),
    };
    let ready = matches!(directory, Ok(true));
    let mut checks =
        vec![Check::new("stats_directory", status, message).suggest("doctor.directory.suggestion")];
    let db = ready.then(|| cli::database_info(&root));
    let check = if let Some(db) = db {
        let status = match db.state {
            "ready" => Pass,
            "absent" => Warn,
            _ => Fail,
        };
        let message = Message::from("doctor.database.summary")
            .with_text("state", cli::database_state_key(db.state))
            .with("bytes", db.bytes);
        Check::new("stats_database", status, message).suggest("doctor.database.suggestion")
    } else {
        Check::new("stats_database", Status::Skipped, "doctor.database.skipped")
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
        Some(bytes) => Message::from("doctor.disk_space.available")
            .with("space", format_args!("{:.1}", bytes as f64 / 1_048_576.0)),
        None => "doctor.disk_space.unknown".into(),
    };
    checks.push(
        Check::new("stats_disk_space", status, message).suggest("doctor.disk_space.suggestion"),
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
            Check::new("ca_certificate", Warn, "doctor.ca.directory_unresolved")
                .suggest("doctor.ca.directory_suggestion"),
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
    let scope = if automatic {
        "doctor.ca.default"
    } else {
        "doctor.ca.custom"
    };
    let usable =
        !key_missing && cert.is_ok() && ca::LocalCa::open(&dir, true).is_ok_and(|ca| ca.is_some());
    let (status, message) = if no_pair {
        (Skipped, "doctor.ca.no_key")
    } else if key_missing {
        (Fail, "doctor.ca.missing_key")
    } else if usable
        || ca::private(&dir, true)
            .and_then(|_| ca::private(&key, false))
            .is_ok()
    {
        (Pass, "doctor.ca.permissions_passed")
    } else {
        (Fail, "doctor.ca.permissions_failed")
    };
    let mut checks = vec![
        Check::new(
            "ca_key_permissions",
            status,
            Message::from(message).with_text("scope", scope),
        )
        .suggest("doctor.ca.permissions_suggestion"),
    ];
    let cert_check = match &cert {
        Ok(cert) => certificate_check(scope, cert, usable),
        Err(_) if no_pair => Check::new(
            "ca_certificate",
            Warn,
            Message::from("doctor.ca.not_configured").with_text("scope", scope),
        ),
        Err(_) => Check::new(
            "ca_certificate",
            Fail,
            Message::from("doctor.ca.unreadable").with_text("scope", scope),
        ),
    };
    checks.push(cert_check.suggest("doctor.ca.certificate_suggestion"));
    let (status, message) = match cert.as_ref().map(trust::trusted) {
        Ok(Ok(true)) => (Pass, "doctor.ca.trusted"),
        Ok(Ok(false)) => (Warn, "doctor.ca.untrusted"),
        Ok(Err(_)) => (Warn, "doctor.ca.trust_unknown"),
        Err(_) => (Skipped, "doctor.ca.trust_skipped"),
    };
    let trust_hint = if automatic {
        "doctor.ca.default_trust_suggestion"
    } else {
        "doctor.ca.custom_trust_suggestion"
    };
    checks.push(
        Check::new(
            "ca_trust",
            status,
            Message::from(message).with_text("scope", scope),
        )
        .suggest(trust_hint),
    );
    if let Some(saved) = saved {
        let (status, message) = match saved.as_deref() {
            Ok(b"off") => (Pass, "doctor.ca.automatic_off"),
            Ok(state)
                if cert.is_ok_and(|cert| {
                    format!("{:x}", Sha256::digest(cert.as_ref())).as_bytes() == state
                }) =>
            {
                (Pass, "doctor.ca.automatic_matches")
            }
            Ok(state) if state.starts_with(b"pending-") => (Fail, "doctor.ca.automatic_pending"),
            Ok(_) => (Fail, "doctor.ca.automatic_unverified"),
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                (Skipped, "doctor.ca.automatic_absent")
            }
            Err(_) => (Fail, "doctor.ca.automatic_unreadable"),
        };
        checks.push(
            Check::new("ca_automatic", status, message).suggest("doctor.ca.automatic_suggestion"),
        );
    }
    checks
}

#[derive(Clone, Debug)]
pub struct CaDiagnostic {
    label: &'static str,
    message: Message,
}

impl CaDiagnostic {
    pub fn render(&self, i18n: I18n) -> (&'static str, String) {
        (i18n.text(self.label), self.message.render(i18n))
    }
}

pub fn ca_summary(custom: Option<PathBuf>) -> Vec<CaDiagnostic> {
    ca_checks(custom)
        .into_iter()
        .filter_map(|check| {
            let label = match check.id {
                "ca_certificate" => "doctor.ca.summary.certificate",
                "ca_trust" => "doctor.ca.summary.trust",
                "ca_key_permissions" => "doctor.ca.summary.key_permissions",
                _ => return None,
            };
            Some(CaDiagnostic {
                label,
                message: check.message,
            })
        })
        .collect()
}

fn certificate_check(scope: &'static str, der: &[u8], usable: bool) -> Check {
    let (status, message) = if let Ok((_, cert)) = x509_parser::parse_x509_certificate(der) {
        let now = OffsetDateTime::now_utc();
        let start = cert.validity().not_before.to_datetime();
        let end = cert.validity().not_after.to_datetime();
        if now < start || now >= end {
            (
                Status::Fail,
                Message::from("doctor.ca.invalid_dates")
                    .with("start", start)
                    .with("end", end),
            )
        } else if !usable {
            (Status::Fail, Message::from("doctor.ca.unusable_pair"))
        } else {
            let status = if end - now < time::Duration::days(30) {
                Status::Warn
            } else {
                Status::Ok
            };
            (status, Message::from("doctor.ca.expiry").with("end", end))
        }
    } else {
        (Status::Fail, Message::from("doctor.ca.malformed"))
    };
    Check::new("ca_certificate", status, message.with_text("scope", scope))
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
            checks.extend(proxy_check(
                listen,
                "doctor.npm.source_environment",
                key,
                &value,
            ));
        }
    }
    let user = npm_env("npm_config_userconfig")
        .map(PathBuf::from)
        .or_else(|| env::home_dir().map(|home| home.join(".npmrc")));
    let project = env::current_dir().ok().map(|path| path.join(".npmrc"));
    let global = npm_env("npm_config_globalconfig").map(PathBuf::from);
    for (source, path) in [
        ("doctor.npm.source_project", project),
        ("doctor.npm.source_user", user),
        ("doctor.npm.source_global", global),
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
                Check::new(
                    "npm_proxy",
                    Status::Warn,
                    Message::from("doctor.npm.unreadable").with_text("source", source),
                )
                .suggest("doctor.npm.read_suggestion"),
            ),
        }
    }
    if checks.is_empty() {
        checks.push(
            Check::new("npm_proxy", Status::Warn, "doctor.npm.absent")
                .suggest("doctor.npm.absent_suggestion"),
        );
    }
    checks
}

fn npm_env(key: &str) -> Option<std::ffi::OsString> {
    env::var_os(key).or_else(|| env::var_os(key.to_ascii_uppercase()))
}

fn proxy_check(listen: SocketAddr, source: &'static str, key: &str, value: &str) -> Option<Check> {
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
    let (status, message) = if matches {
        (Status::Ok, "doctor.npm.matches")
    } else {
        (Status::Warn, "doctor.npm.differs")
    };
    Some(
        Check::new(
            "npm_proxy",
            status,
            Message::from(message)
                .with_text("source", source)
                .with("key", key),
        )
        .suggest("doctor.npm.address_suggestion"),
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
