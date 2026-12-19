use std::{future::Future, net::SocketAddr, sync::Arc, time::Duration};

use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use http::{Method, Request, Response, StatusCode, header};
use http_body_util::{BodyExt, Empty};
use hyper::{body::Incoming, client::conn::http1, upgrade};
use hyper_util::rt::TokioIo;
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::TcpStream,
    time::timeout,
};
use tokio_rustls::{
    TlsConnector,
    rustls::{ClientConfig, RootCertStore, crypto::ring, pki_types::ServerName},
};
use url::{Position, Url};

use super::{Check, Status};

const DEADLINE: Duration = Duration::from_secs(5);
const HTTP_URL: &str = "http://example.com/";
const HTTPS_URL: &str = "https://registry.npmjs.org/is-number/-/is-number-7.0.0.tgz";

pub(super) async fn run(
    proxy: SocketAddr,
    http_url: Option<&str>,
    https_url: Option<&str>,
) -> Vec<Check> {
    let http = target(http_url.unwrap_or(HTTP_URL), "http");
    let https = target(https_url.unwrap_or(HTTPS_URL), "https");
    let (http, (https, range)) = tokio::join!(check_http(proxy, http), check_https(proxy, https));
    vec![http, https, range]
}

fn target(input: &str, scheme: &str) -> Result<Url> {
    let url = Url::parse(input)?;
    ensure!(
        url.scheme() == scheme
            && url.host().is_some()
            && url.port() != Some(0)
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none(),
        "invalid probe URL"
    );
    Ok(url)
}

async fn check_http(proxy: SocketAddr, url: Result<Url>) -> Check {
    let id = "http_forwarding";
    let Ok(url) = url else {
        return invalid_url(id, "--http-url");
    };
    let probe = async {
        let stream = TcpStream::connect(proxy).await?;
        let req = request(&url, url.as_str(), false)?;
        let code = exchange(stream, req, |res| async move { Ok(res.status()) }).await?;
        Ok(response_status(code))
    };
    let (status, message) = bounded(probe).await.unwrap_or_else(failure);
    Check::new(id, status, message)
        .suggest("Verify the forward proxy and try a reachable endpoint with --http-url.")
}

async fn check_https(proxy: SocketAddr, url: Result<Url>) -> (Check, Check) {
    let (https, range) = ("https_forwarding", "range");
    let skipped = Check::new(range, Status::Skipped, "HTTPS test endpoint unavailable.");
    let Ok(url) = url else {
        return (invalid_url(https, "--https-url"), skipped);
    };
    let deadline = tokio::time::Instant::now() + DEADLINE;
    let probe = async {
        let tls = tokio::task::spawn_blocking(connector).await??;
        https_probe(proxy, &url, tls, deadline).await
    };
    let suggestion =
        "Check the native CA trust and forward proxy, or try another endpoint with --https-url.";
    match bounded(probe).await {
        Ok((code, result)) => {
            let (status, message) = response_status(code);
            if status == Status::Fail {
                return (
                    Check::new(https, status, message).suggest(suggestion),
                    skipped,
                );
            }
            let message = format!("Verified TLS and received HTTP {}.", code.as_u16());
            let (range_status, range_message) =
                result.unwrap_or_else(|_| failure("Invalid Range response body."));
            (
                Check::new(https, Status::Ok, message),
                Check::new(range, range_status, range_message)
                    .suggest("Try an origin with byte-range support via --https-url."),
            )
        }
        Err(message) => {
            let failure = Check::new(https, Status::Fail, message).suggest(suggestion);
            (failure, skipped)
        }
    }
}

fn invalid_url(id: &'static str, flag: &str) -> Check {
    Check::new(id, Status::Fail, format!("Invalid endpoint supplied via {flag}.")).suggest("Use an absolute URL with the requested scheme and omit authentication, queries and fragments.")
}

fn connector() -> Result<TlsConnector> {
    let mut roots = RootCertStore::empty();
    roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
    ensure!(!roots.is_empty(), "no native TLS roots");
    let config = ClientConfig::builder_with_provider(Arc::new(ring::default_provider()))
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(TlsConnector::from(Arc::new(config)))
}

async fn https_probe(
    proxy: SocketAddr,
    url: &Url,
    connector: TlsConnector,
    deadline: tokio::time::Instant,
) -> Result<(StatusCode, Result<Outcome>)> {
    let host = url.host_str().context("missing host")?;
    let authority = format!(
        "{host}:{}",
        url.port_or_known_default().context("missing port")?
    );
    let req = Request::builder()
        .method(Method::CONNECT)
        .uri(&authority)
        .header(header::HOST, &authority)
        .body(Empty::new())?;
    let stream = TcpStream::connect(proxy).await?;
    let tunnel = exchange(stream, req, |mut res| async move {
        ensure!(res.status().is_success(), "CONNECT refused");
        Ok(upgrade::on(&mut res).await?)
    })
    .await?;
    let name = ServerName::try_from(host.trim_matches(['[', ']']).to_owned())?;
    let tls = connector.connect(name, TokioIo::new(tunnel)).await?;
    let path = &url[Position::BeforePath..Position::AfterPath];
    exchange(tls, request(url, path, true)?, |response| async {
        let code = response.status();
        let range = match tokio::time::timeout_at(deadline, range_status(response)).await {
            Ok(result) => result,
            Err(_) => Ok(failure("Range body did not complete before the deadline.")),
        };
        Ok((code, range))
    })
    .await
}

fn request(url: &Url, uri: &str, range: bool) -> Result<Request<Empty<Bytes>>> {
    let mut req = Request::builder()
        .method(if range { Method::GET } else { Method::HEAD })
        .uri(uri)
        .header(
            header::HOST,
            &url[Position::BeforeHost..Position::AfterPort],
        )
        .header(header::CONNECTION, "close");
    if range {
        req = req
            .header(header::RANGE, "bytes=0-0")
            .header(header::ACCEPT_ENCODING, "identity");
    }
    Ok(req.body(Empty::new())?)
}

async fn exchange<T, F, R>(
    stream: T,
    req: Request<Empty<Bytes>>,
    read: impl FnOnce(Response<Incoming>) -> F,
) -> Result<R>
where
    T: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    F: Future<Output = Result<R>>,
{
    let (mut sender, conn) = http1::Builder::new()
        .max_buf_size(8192)
        .handshake(TokioIo::new(stream))
        .await?;
    let response = async { read(sender.send_request(req).await?).await };
    tokio::pin!(response);
    tokio::select! {
        biased;
        result = &mut response => result,
        result = conn.with_upgrades() => { result?; response.await }
    }
}

type Outcome = (Status, String);

fn response_status(code: StatusCode) -> Outcome {
    let status = if code.is_success() || code.is_redirection() {
        Status::Ok
    } else {
        Status::Fail
    };
    (status, format!("Endpoint returned HTTP {}.", code.as_u16()))
}

async fn range_status(mut res: Response<Incoming>) -> Result<Outcome> {
    let code = res.status();
    if code != StatusCode::PARTIAL_CONTENT {
        let status = if code.is_success()
            || code.is_redirection()
            || code == StatusCode::RANGE_NOT_SATISFIABLE
        {
            Status::Warn
        } else {
            Status::Fail
        };
        return Ok((
            status,
            format!("One-byte Range request returned HTTP {}.", code.as_u16()),
        ));
    }
    let headers = res.headers();
    let ranges = headers.get_all(header::CONTENT_RANGE);
    let mut ranges = ranges.iter();
    let total = ranges
        .next()
        .and_then(|v| v.to_str().ok())
        .and_then(|v| {
            let (unit, range) = v.split_once(' ')?;
            unit.eq_ignore_ascii_case("bytes")
                .then(|| range.strip_prefix("0-0/"))
                .flatten()
        })
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(0);
    if total == 0
        || ranges.next().is_some()
        || headers
            .get(header::CONTENT_LENGTH)
            .is_some_and(|v| v != "1")
        || headers
            .get(header::CONTENT_ENCODING)
            .is_some_and(|v| !v.as_bytes().eq_ignore_ascii_case(b"identity"))
    {
        return Ok((
            Status::Fail,
            "The partial response had inconsistent Range headers.".into(),
        ));
    }
    let body = res.body_mut();
    let mut bytes = 0;
    while let Some(frame) = body.frame().await {
        if let Ok(data) = frame?.into_data() {
            bytes += data.len();
            if bytes > 1 {
                break;
            }
        }
    }
    Ok(if bytes == 1 {
        (
            Status::Ok,
            format!("Received byte 0 of {total} bytes (HTTP 206)."),
        )
    } else {
        (
            Status::Fail,
            "The partial response did not contain exactly one byte.".into(),
        )
    })
}

async fn bounded<T>(probe: impl Future<Output = Result<T>>) -> Result<T, &'static str> {
    match timeout(DEADLINE, probe).await {
        Ok(Ok(outcome)) => Ok(outcome),
        Ok(Err(_)) => Err("Connection, TLS validation or HTTP exchange failed."),
        Err(_) => Err("Probe exceeded five seconds."),
    }
}

fn failure(message: &str) -> Outcome {
    (Status::Fail, message.into())
}
