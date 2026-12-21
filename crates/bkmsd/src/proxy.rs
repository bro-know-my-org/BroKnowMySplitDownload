use crate::share::Pool;
use crate::{
    i18n::I18n,
    stats::{
        delivery::Delivery,
        model::{Entry, ErrorKind},
    },
    telemetry::Reporter,
};
use std::{convert::Infallible, net::SocketAddr};

use anyhow::{Context, Result, ensure};
use bkmsd_core::{Body, Engine};
use bytes::Bytes;
use http::{Method, Request, Response, StatusCode, Uri, header};
use http_body_util::{Either, Empty};
use hyper::{body::Incoming, server::conn::http1, service::service_fn};
use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;

pub async fn serve(
    reporter: &crate::telemetry::Reporter,
    engine: Engine,
    listen: SocketAddr,
    upstream: Uri,
    pool: Option<Pool>,
    stop: crate::lifecycle::Shutdown,
    i18n: I18n,
) -> Result<()> {
    let listener = TcpListener::bind(listen)
        .await
        .context(i18n.text("cli.proxy.error.bind"))?;
    let address = listener.local_addr()?;
    eprintln!("Listening on http://{address}");
    reporter.listening(address);
    run(engine, listener, upstream, pool, stop, reporter.clone()).await
}

async fn run(
    engine: Engine,
    listener: TcpListener,
    upstream: Uri,
    pool: Option<Pool>,
    stop: crate::lifecycle::Shutdown,
    reporter: Reporter,
) -> Result<()> {
    crate::lifecycle::accept(listener, stop, |socket, mut stop| {
        // Keep loopback queuing from masking a paused progressive reader.
        // The OS may clamp this hint. Failure leaves its normal default.
        if engine.config().progressive && engine.config().accelerate {
            let _ = socket2::SockRef::from(&socket).set_send_buffer_size(128 * 1024);
        }
        let pool = pool.clone();
        let engine = engine.clone();
        let upstream = upstream.clone();
        let reporter = reporter.clone();
        async move {
            let _connection = reporter.connection();
            let delivery = Delivery::new(reporter.0.is_some());
            let service = service_fn(|request| {
                route(
                    &engine,
                    &upstream,
                    request,
                    pool.as_ref(),
                    &reporter,
                    Entry::Serve,
                    &delivery,
                )
            });
            let conn = http1::Builder::new()
                .serve_connection(TokioIo::new(delivery.wrap(socket)), service);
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

pub fn validate(listen: SocketAddr, upstream: &Uri, i18n: I18n) -> Result<()> {
    ensure!(
        listen.ip().is_loopback(),
        i18n.text("cli.proxy.error.loopback")
    );
    validate_origin(upstream, i18n)
}

fn validate_origin(uri: &Uri, i18n: I18n) -> Result<()> {
    ensure!(
        matches!(uri.scheme_str(), Some("http" | "https"))
            && uri.host().is_some_and(|host| !host.is_empty())
            && uri.authority().is_some_and(|a| !a.as_str().contains('@'))
            && uri.path() == "/"
            && uri.query().is_none(),
        i18n.text("cli.serve.error.upstream_origin")
    );
    // http::Uri accepts some invalid ports as part of the authority.
    let authority = uri.authority().unwrap().as_str();
    ensure!(
        authority == uri.host().unwrap() || uri.port_u16().is_some_and(|p| p != 0),
        i18n.text("cli.serve.error.upstream_port")
    );
    Ok(())
}

fn map_request<B>(origin: &Uri, request: &mut Request<B>) -> Result<(), StatusCode> {
    if request.method() == Method::CONNECT {
        return Err(StatusCode::METHOD_NOT_ALLOWED);
    }
    if request.headers().contains_key(header::UPGRADE)
        || request
            .headers()
            .get_all(header::CONNECTION)
            .iter()
            .any(|value| {
                value
                    .as_bytes()
                    .split(|&b| b == b',')
                    .any(|token| token.trim_ascii().eq_ignore_ascii_case(b"upgrade"))
            })
    {
        return Err(StatusCode::BAD_REQUEST);
    }
    let target = request.uri();
    if target.scheme().is_some() || target.authority().is_some() || !target.path().starts_with('/')
    {
        return Err(StatusCode::BAD_REQUEST);
    }
    // Replace only the raw path and query. URL joining could reinterpret // as a host.
    let mut parts = origin.clone().into_parts();
    parts.path_and_query = target.path_and_query().cloned();
    *request.uri_mut() = Uri::from_parts(parts).map_err(|_| StatusCode::BAD_REQUEST)?;
    Ok(())
}

pub(crate) async fn handle(
    engine: &Engine,
    origin: &Uri,
    request: Request<Incoming>,
    reporter: &Reporter,
    delivery: &Delivery,
) -> Result<Response<Either<Body, Empty<Bytes>>>, Infallible> {
    route(
        engine,
        origin,
        request,
        None,
        reporter,
        Entry::Https,
        delivery,
    )
    .await
}

async fn route(
    engine: &Engine,
    origin: &Uri,
    mut request: Request<Incoming>,
    pool: Option<&Pool>,
    reporter: &Reporter,
    entry: Entry,
    delivery: &Delivery,
) -> Result<Response<Either<Body, Empty<Bytes>>>, Infallible> {
    let body_allowed = request.method() != Method::HEAD;
    let mut task = reporter.task(
        entry,
        origin.host(),
        request.uri().path().rsplit('/').next(),
        request.method() == Method::GET,
    );
    let status = match map_request(origin, &mut request) {
        Err(status) => {
            task.finish(Some(ErrorKind::InvalidRequest));
            status
        }
        Ok(()) => {
            let result = match pool {
                Some(pool) => pool.forward(engine, request, &task).await,
                None if task.tracked() => engine.forward_tracked(request, task.stats()).await,
                None => engine.forward(request).await,
            };
            match result {
                Ok(response) if response.status() != StatusCode::SWITCHING_PROTOCOLS => {
                    return Ok(task
                        .response(response, body_allowed, delivery)
                        .map(Either::Left));
                }
                result => {
                    let fallback = if task.has_segments() {
                        ErrorKind::Segment
                    } else {
                        ErrorKind::Connection
                    };
                    task.finish(Some(
                        result.err().as_ref().map_or(ErrorKind::Http, |error| {
                            ErrorKind::classify(error, fallback)
                        }),
                    ));
                    StatusCode::BAD_GATEWAY
                }
            }
        }
    };
    Ok(rejection(status))
}

pub(crate) fn rejection(status: StatusCode) -> Response<Either<Body, Empty<Bytes>>> {
    let mut response = Response::new(Either::Right(Empty::new()));
    *response.status_mut() = status;
    response.headers_mut().insert(
        header::CONNECTION,
        header::HeaderValue::from_static("close"),
    );
    response
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_http_origins_are_accepted() {
        for origin in ["http://localhost", "https://[::1]:8443/"] {
            validate_origin(&origin.parse().unwrap(), I18n::default()).unwrap();
        }
        for origin in [
            "/",
            "ftp://example.org",
            "http://name@example.org",
            "http://example.org/base",
            "http://example.org/?key",
            "http://example.org:99999",
        ] {
            assert!(
                validate_origin(&origin.parse().unwrap(), I18n::default()).is_err(),
                "{origin}"
            );
        }
    }

    #[test]
    fn preserves_raw_target_and_passthrough_semantics() {
        let origin = "https://origin.test:8443".parse().unwrap();
        let mut request = Request::post("//other.test/a%2Fb?x=1&x=%26")
            .header(header::HOST, "other.test")
            .header(header::IF_MATCH, "\"tag\"")
            .body("payload")
            .unwrap();
        map_request(&origin, &mut request).unwrap();
        assert_eq!(
            request.uri(),
            "https://origin.test:8443//other.test/a%2Fb?x=1&x=%26"
        );
        assert_eq!(request.method(), Method::POST);
        assert_eq!(request.headers()[header::IF_MATCH], "\"tag\"");
        assert_eq!(*request.body(), "payload");
    }

    #[test]
    fn rejects_proxy_forms_and_protocol_switches() {
        let origin = "http://origin.test".parse().unwrap();
        for builder in [
            Request::get("http://other.test/a"),
            Request::get("other.test:443"),
            Request::options("*"),
            Request::connect("other.test:443"),
            Request::get("/").header(header::UPGRADE, "websocket"),
            Request::get("/")
                .header(header::CONNECTION, "close")
                .header(header::CONNECTION, "keep-alive, UpGrade"),
        ] {
            assert!(map_request(&origin, &mut builder.body(()).unwrap()).is_err());
        }
    }

    #[tokio::test]
    async fn disconnect_cancels_pending_upstream_request() -> Result<()> {
        use tokio::{
            io::{AsyncReadExt, AsyncWriteExt},
            net::TcpStream,
            time::{Duration, timeout},
        };
        let origin = TcpListener::bind("127.0.0.1:0").await?;
        let upstream = format!("http://{}", origin.local_addr()?).parse()?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let (_shutdown, stop) = tokio::sync::watch::channel(());
        let server = tokio::spawn(run(
            Engine::new(Default::default())?,
            listener,
            upstream,
            None,
            stop,
            Reporter::default(),
        ));
        timeout(Duration::from_secs(5), async {
            let mut client = TcpStream::connect(addr).await?;
            client
                .write_all(b"HEAD /file?k=v HTTP/1.1\r\nHost: other.test\r\n\r\n")
                .await?;
            let (mut socket, _) = origin.accept().await?;
            let mut headers = Vec::new();
            while !headers.ends_with(b"\r\n\r\n") {
                headers.push(socket.read_u8().await?);
            }
            assert!(headers.starts_with(b"HEAD /file?k=v HTTP/1.1\r\n"));
            assert!(!String::from_utf8_lossy(&headers).contains("other.test"));
            drop(client);
            assert_eq!(socket.read(&mut [0]).await?, 0);
            Ok::<_, anyhow::Error>(())
        })
        .await??;
        server.abort();
        Ok(())
    }
}
