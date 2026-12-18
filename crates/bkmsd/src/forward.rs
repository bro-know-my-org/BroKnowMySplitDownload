use std::{
    convert::Infallible,
    net::{Ipv6Addr, SocketAddr},
    path::{Path, PathBuf},
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use bkmsd_core::{Body, Engine};
use bytes::Bytes;
use http::{Method, Request, Response, StatusCode, header, uri::Authority};
use http_body_util::{Either, Empty};
use hyper::{body::Incoming, server::conn::http1, service::service_fn};
use hyper_util::rt::TokioIo;
use tokio::{
    io::copy_bidirectional,
    net::{TcpSocket, TcpStream},
    time::timeout,
};

use crate::tls::Endpoint;
mod ca;
#[cfg(any(target_os = "windows", target_os = "macos"))]
mod desktop;
pub mod trust;

#[derive(Clone)]
enum Tls {
    Fixed(Endpoint),
    Dynamic(std::sync::Arc<ca::LocalCa>, u16),
}

#[derive(Default, clap::Args, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Options {
    /// Emit aggregate HTTP counters to stderr every N seconds (0 disables).
    #[arg(long)]
    pub stats_secs: Option<u32>,
    /// Loopback listener (default 127.0.0.1:8899).
    #[arg(long)]
    listen: Option<SocketAddr>,
    /// Skip first-run questions while respecting previously saved CA choices.
    #[arg(long)]
    #[serde(skip)]
    no_prompt: bool,
    /// Always tunnel CONNECT without prompting or using saved CA settings.
    #[arg(long, conflicts_with_all = ["tls_origin", "ca_dir", "ca_port"])]
    #[serde(skip)]
    tunnel_only: bool,
    /// Generate or reuse a private local CA for HTTPS downloads (DNS names only).
    #[arg(long, conflicts_with = "tls_origin")]
    ca_dir: Option<PathBuf>,
    /// CONNECT port for local CA mode (default 443).
    #[arg(long)]
    ca_port: Option<u16>,
    /// Terminate TLS only for this exact DNS name and port.
    #[arg(long, value_name="HOST:PORT", requires_all=["tls_cert","tls_key"])]
    tls_origin: Option<String>,
    /// PEM server certificate chain.
    #[arg(long, requires = "tls_origin")]
    tls_cert: Option<PathBuf>,
    /// PEM server key for the configured origin.
    #[arg(long, requires = "tls_origin")]
    tls_key: Option<PathBuf>,
}

impl Options {
    pub fn merge(&mut self, file: Self, path: Option<&Path>) {
        self.listen = self.listen.or(file.listen);
        self.stats_secs = self.stats_secs.or(file.stats_secs);
        if !self.tunnel_only && self.tls_origin.is_none() {
            self.ca_port = self.ca_port.or(file.ca_port);
        }
        // Never combine an origin from one source with credentials from another.
        if !self.tunnel_only && self.tls_origin.is_none() && self.ca_dir.is_none() {
            let base = path.and_then(Path::parent).unwrap_or(Path::new(""));
            self.ca_dir = file.ca_dir.map(|p| {
                if p.as_os_str().is_empty() {
                    p
                } else {
                    base.join(p)
                }
            });
            self.tls_origin = file.tls_origin;
            self.tls_cert = file.tls_cert.map(|p| base.join(p));
            self.tls_key = file.tls_key.map(|p| base.join(p));
        }
    }
}

fn build_engine(config: bkmsd_core::Config, tls: Option<&Tls>) -> Result<Engine> {
    match tls {
        Some(Tls::Dynamic(ca, _)) => Engine::new_excluding_root(config, ca.der()),
        Some(Tls::Fixed(_)) => Engine::new(config),
        None => Engine::new_tunnel(config),
    }
}

pub async fn serve(
    reporter: &crate::telemetry::Reporter,
    config: bkmsd_core::Config,
    options: Options,
    check: bool,
    mut stop: crate::lifecycle::Shutdown,
) -> Result<()> {
    Engine::validate_config(&config)?;
    let listen = options.listen.unwrap_or(([127, 0, 0, 1], 8899).into());
    ensure!(
        listen.ip().is_loopback(),
        "proxy requires a loopback address"
    );
    ensure!(
        options.ca_port.is_none() || options.ca_dir.is_some(),
        "ca_port requires ca_dir"
    );
    let mut tls = if let Some(dir) = &options.ca_dir {
        ensure!(
            options.tls_origin.is_none() && options.tls_cert.is_none() && options.tls_key.is_none(),
            "local CA and fixed TLS settings are mutually exclusive"
        );
        let port = options.ca_port.unwrap_or(443);
        ensure!(
            port > 0 && !dir.as_os_str().is_empty(),
            "expected a CA directory and nonzero port"
        );
        ca::LocalCa::load(dir, check)
            .await?
            .map(|ca| Tls::Dynamic(std::sync::Arc::new(ca), port))
    } else {
        match (&options.tls_origin, options.tls_cert, options.tls_key) {
            (Some(origin), Some(cert), Some(key)) => Some(Tls::Fixed(Endpoint::load(
                origin.parse().context("invalid TLS origin")?,
                cert,
                key,
            )?)),
            (None, None, None) => None,
            _ => anyhow::bail!("TLS origin, certificate and key must be provided together"),
        }
    };
    if check {
        if options.ca_dir.is_some() && tls.is_none() {
            Engine::new(config)?;
        } else {
            build_engine(config, tls.as_ref())?;
        }
        let mut report = serde_json::json!({
            "listen": listen, "stats_secs": options.stats_secs.unwrap_or_default(),
            "tls_origin": options.tls_origin,
        });
        if options.ca_dir.is_some() {
            report["ca_port"] = options.ca_port.unwrap_or(443).into();
        }
        println!("{report}");
        return Ok(());
    }
    let socket = if listen.is_ipv4() {
        TcpSocket::new_v4()?
    } else {
        TcpSocket::new_v6()?
    };
    let prompt =
        tls.is_none() && !options.tunnel_only && !options.no_prompt && trust::needs_prompt();
    #[cfg(unix)]
    socket.set_reuseaddr(true)?;
    socket.bind(listen)?;
    #[cfg(target_os = "linux")]
    if prompt {
        // Reuse TIME_WAIT addresses at bind, then reserve this port during consent.
        socket.set_reuseaddr(false)?;
    }
    if tls.is_none() && !options.tunnel_only {
        let setup = tokio::select! {
            _ = stop.changed() => return Ok(()),
            setup = trust::automatic(prompt) => setup,
        };
        match setup {
            Ok(Some(ca)) => tls = Some(Tls::Dynamic(std::sync::Arc::new(ca), 443)),
            Ok(None) => {}
            Err(err) => eprintln!("HTTPS setup failed ({err:#}). Using CONNECT tunnels."),
        }
    }
    let engine = reporter.attach(match build_engine(config.clone(), tls.as_ref()) {
        Err(err) if options.ca_dir.is_none() && matches!(tls, Some(Tls::Dynamic(..))) => {
            eprintln!("HTTPS setup failed ({err:#}). Using CONNECT tunnels.");
            tls = None;
            Engine::new_tunnel(config)?
        }
        result => result?,
    });
    #[cfg(target_os = "linux")]
    if prompt {
        socket.set_reuseaddr(true)?;
    }
    let listener = socket.listen(1024)?;
    eprintln!("Listening on http://{}", listener.local_addr()?);
    reporter.listening();
    crate::lifecycle::accept(listener, stop, |socket, mut stop| {
        let engine = engine.clone();
        let tls = tls.clone();
        async move {
            let upgrades = stop.clone();
            let service =
                service_fn(|request| handle(&engine, tls.as_ref(), request, upgrades.clone()));
            let conn = http1::Builder::new()
                .serve_connection(TokioIo::new(socket), service)
                .with_upgrades();
            tokio::pin!(conn);
            tokio::select! {
                _ = &mut conn => {}
                _ = stop.changed() => {
                    conn.as_mut().graceful_shutdown();
                    let _ = conn.await;
                }
            }
        }
    })
    .await
}

type Reply = Response<Either<Body, Empty<Bytes>>>;

fn empty(status: StatusCode) -> Reply {
    let mut response = Response::new(Either::Right(Empty::new()));
    *response.status_mut() = status;
    response
}

fn valid_host(authority: &Authority) -> bool {
    let host = authority.host();
    if host.is_empty() || authority.as_str().contains('@') {
        return false;
    }
    if let Some(ip) = host.strip_prefix('[').and_then(|h| h.strip_suffix(']')) {
        if ip.parse::<Ipv6Addr>().is_err() {
            return false;
        }
    } else if host.contains(['[', ']', ':']) {
        return false;
    }
    let suffix = &authority.as_str()[host.len()..];
    suffix.is_empty()
        || (suffix.starts_with(':')
            && suffix[1..].bytes().all(|b| b.is_ascii_digit())
            && authority.port_u16().is_some_and(|p| p != 0))
}

async fn handle(
    engine: &Engine,
    tls: Option<&Tls>,
    mut req: Request<Incoming>,
    stop: crate::lifecycle::Shutdown,
) -> Result<Reply, Infallible> {
    let bad = || Ok(empty(StatusCode::BAD_REQUEST));
    let Some(authority) = req.uri().authority().filter(|a| valid_host(a)) else {
        return bad();
    };
    if req.headers().contains_key(header::UPGRADE)
        || req.headers().contains_key(header::PROXY_AUTHORIZATION)
        || req.headers().get_all(header::CONNECTION).iter().any(|v| {
            v.as_bytes()
                .split(|&b| b == b',')
                .any(|t| t.trim_ascii().eq_ignore_ascii_case(b"upgrade"))
        })
    {
        return bad();
    }
    if req.method() != Method::CONNECT {
        if req.uri().scheme_str() != Some("http") {
            return bad();
        }
        return Ok(match engine.forward(req).await {
            Ok(response) if response.status() != StatusCode::SWITCHING_PROTOCOLS => {
                response.map(Either::Left)
            }
            _ => empty(StatusCode::BAD_GATEWAY),
        });
    }
    if req.uri().scheme().is_some() || req.uri().path_and_query().is_some() {
        return bad();
    }
    let Some(port) = authority.port_u16() else {
        return bad();
    };
    let endpoint = match tls {
        Some(Tls::Fixed(endpoint)) if endpoint.matches(authority) => Some(endpoint.clone()),
        Some(Tls::Dynamic(ca, selected)) if port == *selected && ca::is_dns(authority.host()) => {
            match ca.endpoint(authority.clone()) {
                Ok(endpoint) => Some(endpoint),
                Err(err) => {
                    static LAST: std::sync::Mutex<Option<std::time::Instant>> =
                        std::sync::Mutex::new(None);
                    if let Ok(mut last) = LAST.try_lock()
                        && last.is_none_or(|t| t.elapsed() >= Duration::from_secs(60))
                    {
                        *last = Some(std::time::Instant::now());
                        eprintln!("Local TLS certificate unavailable: {err}");
                    }
                    return Ok(empty(StatusCode::BAD_GATEWAY));
                }
            }
        }
        _ => None,
    };
    if let Some(endpoint) = endpoint {
        let upgrade = hyper::upgrade::on(&mut req);
        let engine = engine.clone();
        tokio::spawn(async move {
            if let Ok(stream) = upgrade.await {
                let _ = endpoint.serve(engine, stream, stop).await;
            }
        });
    } else {
        let host = authority.host().trim_matches(['[', ']']);
        let mut upstream =
            match timeout(Duration::from_secs(10), TcpStream::connect((host, port))).await {
                Ok(Ok(stream)) => stream,
                Ok(Err(_)) => return Ok(empty(StatusCode::BAD_GATEWAY)),
                Err(_) => return Ok(empty(StatusCode::GATEWAY_TIMEOUT)),
            };
        let upgrade = hyper::upgrade::on(&mut req);
        tokio::spawn(async move {
            if let Ok(stream) = upgrade.await {
                let _active = stop;
                let _ = copy_bidirectional(&mut TokioIo::new(stream), &mut upstream).await;
            }
        });
    }
    Ok(empty(StatusCode::OK))
}
