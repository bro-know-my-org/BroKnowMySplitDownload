//! Each TLS endpoint is bound to one CONNECT authority.
use crate::stats::{
    delivery::Delivery,
    model::{Entry, ErrorKind},
};
use anyhow::{Result, ensure};
use bkmsd_core::Engine;
use http::{Uri, header::HOST, uri::Authority};
use hyper::{server::conn::http1, service::service_fn, upgrade::Upgraded};
use hyper_util::rt::TokioIo;
use std::{path::PathBuf, sync::Arc, time::Duration};
use tokio_rustls::{
    TlsAcceptor,
    rustls::{
        ServerConfig,
        crypto::ring,
        pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
        server::ResolvesServerCertUsingSni,
        sign::CertifiedKey,
    },
};

#[derive(Clone)]
pub struct Endpoint {
    origin: Uri,
    accept: TlsAcceptor,
}

impl Endpoint {
    pub fn load(authority: Authority, cert: PathBuf, key: PathBuf) -> Result<Self> {
        ensure!(
            authority.port_u16().is_some_and(|p| p > 0) && !authority.as_str().contains('@'),
            "expected DNS name and port"
        );
        let chain = CertificateDer::pem_file_iter(cert)?.collect::<Result<Vec<_>, _>>()?;
        Self::new(authority, chain, PrivateKeyDer::from_pem_file(key)?)
    }

    pub fn new(
        authority: Authority,
        chain: Vec<CertificateDer<'static>>,
        key: PrivateKeyDer<'static>,
    ) -> Result<Self> {
        let provider = ring::default_provider();
        let identity = CertifiedKey::from_der(chain, key, &provider)?;
        identity.keys_match()?;
        let mut resolver = ResolvesServerCertUsingSni::new();
        // Also validates that this DNS name is covered by the supplied leaf.
        resolver.add(&authority.host().to_ascii_lowercase(), identity)?;
        let mut config = ServerConfig::builder_with_provider(Arc::new(provider))
            .with_safe_default_protocol_versions()?
            .with_no_client_auth()
            .with_cert_resolver(Arc::new(resolver));
        config.alpn_protocols = vec![b"http/1.1".to_vec()];
        let origin = Uri::builder()
            .scheme("https")
            .authority(authority)
            .path_and_query("/")
            .build()?;
        Ok(Self {
            origin,
            accept: TlsAcceptor::from(Arc::new(config)),
        })
    }

    pub fn matches(&self, target: &Authority) -> bool {
        self.origin.authority() == Some(target)
    }

    pub async fn serve(
        &self,
        engine: Engine,
        stream: Upgraded,
        mut stop: crate::lifecycle::Shutdown,
        reporter: &crate::telemetry::Reporter,
    ) -> Result<bool, ErrorKind> {
        let tls = tokio::select! {
            _ = stop.changed() => return Ok(false),
            result = tokio::time::timeout(
            Duration::from_secs(10),
            self.accept.accept(TokioIo::new(stream)),
        ) => result.map_err(|_| ErrorKind::Timeout)?.map_err(|_| ErrorKind::Tls)?,
        };
        let delivery = Delivery::new(reporter.0.is_some());
        let service = service_fn(|req: http::Request<hyper::body::Incoming>| async {
            let mut hosts = req.headers().get_all(HOST).iter();
            let host = hosts.next().and_then(|h| h.to_str().ok());
            let valid = hosts.next().is_none()
                && host.is_some_and(|h| {
                    h.eq_ignore_ascii_case(self.origin.authority().unwrap().as_str())
                        || (self.origin.port_u16() == Some(443)
                            && h.eq_ignore_ascii_case(self.origin.host().unwrap()))
                });
            if !valid {
                reporter
                    .task(
                        Entry::Https,
                        self.origin.host(),
                        None,
                        req.method() == http::Method::GET,
                    )
                    .finish(Some(ErrorKind::InvalidRequest));
                return Ok(crate::proxy::rejection(http::StatusCode::BAD_REQUEST));
            }
            crate::proxy::handle(&engine, &self.origin, req, reporter, &delivery).await
        });
        let conn =
            http1::Builder::new().serve_connection(TokioIo::new(delivery.wrap(tls)), service);
        tokio::pin!(conn);
        tokio::select! {
            result = &mut conn => result.map_err(|_| ErrorKind::Http)?,
            _ = stop.changed() => {
                conn.as_mut().graceful_shutdown();
                conn.await.map_err(|_| ErrorKind::Http)?;
            }
        }
        Ok(true)
    }
}
