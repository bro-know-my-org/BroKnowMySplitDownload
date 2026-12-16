use std::{
    convert::Infallible,
    net::{Ipv6Addr, SocketAddr},
    time::Duration,
};

use anyhow::{Result, ensure};
use bkmsd_core::{Body, Engine};
use bytes::Bytes;
use http::{Method, Request, Response, StatusCode, header, uri::Authority};
use http_body_util::{Either, Empty};
use hyper::{body::Incoming, server::conn::http1, service::service_fn};
use hyper_util::rt::TokioIo;
use tokio::{
    io::copy_bidirectional,
    net::{TcpListener, TcpStream},
    time::timeout,
};

use crate::tls::Endpoint;

pub async fn serve(
    engine: Engine,
    listen: SocketAddr,
    tls: Option<Endpoint>,
    stop: crate::lifecycle::Shutdown,
) -> Result<()> {
    ensure!(
        listen.ip().is_loopback(),
        "proxy requires a loopback address"
    );
    let listener = TcpListener::bind(listen).await?;
    eprintln!("Listening on http://{}", listener.local_addr()?);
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
    tls: Option<&Endpoint>,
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
    if let Some(endpoint) = tls.filter(|endpoint| endpoint.matches(authority)).cloned() {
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
