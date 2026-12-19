//! Ordered, bounded HTTP range transfers. Drop the response body to cancel.
mod adaptive;
mod observation;
mod range;
mod transfer;
pub use observation::{DecisionReason, Observation};
pub use transfer::{SegmentCache, SegmentFuture, SegmentSource, Sharing};

use anyhow::{Result, ensure};
use bytes::Bytes;
use http::{HeaderMap, Method, Request, Response, Uri, header::*};
use http_body_util::{BodyExt, Empty, StreamBody, combinators::UnsyncBoxBody};
use hyper::body::{Body as _, Incoming};
use hyper_rustls::{HttpsConnector, HttpsConnectorBuilder};
use hyper_util::client::legacy::connect::HttpInfo;
use hyper_util::{
    client::legacy::{Client, connect::HttpConnector},
    rt::TokioExecutor,
};
use std::{
    sync::{
        Arc, OnceLock,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::Duration,
};
use tokio::{sync::Semaphore, time::timeout};

use tokio_rustls::rustls::{ClientConfig, RootCertStore, pki_types::CertificateDer};

enum UpstreamTrust<'a> {
    Native,
    Excluding(&'a [u8]),
    Tunnel,
}

fn upstream_tls(
    errors: &[rustls_native_certs::Error],
    certs: Vec<CertificateDer<'static>>,
    excluded: &[u8],
) -> Result<ClientConfig> {
    let mut local = RootCertStore::empty();
    local.add(CertificateDer::from(excluded))?;
    let anchor = &local.roots[0];
    let mut roots = RootCertStore::empty();
    let (_, ignored) = roots.add_parsable_certificates(certs);
    roots.roots.retain(|root| {
        root.subject != anchor.subject
            || root.subject_public_key_info != anchor.subject_public_key_info
    });
    ensure!(
        !roots.is_empty() || (ignored == 0 && errors.is_empty()),
        "no usable upstream roots after exclusion ({ignored} invalid certificates, native errors: {errors:?})"
    );
    // An empty store deliberately rejects every upstream TLS certificate.
    Ok(ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth())
}

pub type Body = UnsyncBoxBody<Bytes, anyhow::Error>;
/// A locally verified prefix of this exact URI and identity representation.
pub struct Prefix {
    pub bytes: u64,
    pub total: u64,
    pub etag: HeaderValue,
}

type Http = Client<HttpsConnector<HttpConnector>, Body>;
const MIB: usize = 1 << 20;

#[derive(Clone, Debug)]
pub struct Config {
    pub accelerate: bool,
    /// Start with a short first span and grow the queue on downstream demand.
    pub progressive: bool,
    /// Experimentally tune the dispatch width within the configured concurrency.
    pub adaptive: bool,
    pub concurrency: usize,
    pub threshold: u64,
    pub segment_size: usize,
    pub window_size: usize,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            accelerate: true,
            progressive: false,
            adaptive: false,
            concurrency: 4,
            threshold: 8 << 20,
            segment_size: 2 * MIB,
            window_size: 16 * MIB,
        }
    }
}

#[derive(Clone, Default, Debug, serde::Serialize)]
pub struct Stats {
    pub upstream_bytes: Arc<AtomicU64>,
    pub probe_bytes: Arc<AtomicU64>,
    pub requests: Arc<AtomicU64>,
    /// Dispatch targets, not counts of active sockets.
    pub peak_width: Arc<AtomicU64>,
    pub current_width: Arc<AtomicU64>,
    pub width_changes: Arc<AtomicU64>,
    pub rate_limits: Arc<AtomicU64>,
    pub retries: Arc<AtomicU64>,
    /// Distinct HTTP/1.1 socket pairs observed on response headers (capped).
    pub connections: Arc<AtomicU64>,
    pub connections_capped: Arc<std::sync::atomic::AtomicBool>,
    #[serde(skip)]
    shared: Arc<StatsShared>,
    pub decision: &'static str,
}

type SocketPair = (std::net::SocketAddr, std::net::SocketAddr);

#[derive(Default, Debug)]
struct StatsShared {
    sockets: std::sync::Mutex<std::collections::HashSet<SocketPair>>,
    observation: OnceLock<Arc<observation::Tracker>>,
    upload_bytes: AtomicU64,
    workers: AtomicU64,
}

struct Worker(Arc<StatsShared>);

impl Drop for Worker {
    fn drop(&mut self) {
        self.0
            .workers
            .fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
    }
}

#[derive(Clone, Copy)]
enum Upstream {
    Stream,
    Probe,
    Segment { retry: bool },
}

impl Stats {
    pub fn upload_bytes(&self) -> u64 {
        self.shared.upload_bytes.load(Relaxed)
    }

    /// Outstanding spawned segment jobs may still finalize their accounting on drop.
    pub fn workers_active(&self) -> bool {
        self.shared
            .workers
            .load(std::sync::atomic::Ordering::Acquire)
            != 0
    }

    fn worker(&self) -> Worker {
        self.shared.workers.fetch_add(1, Relaxed);
        Worker(self.shared.clone())
    }

    /// Snapshot observations shared by clones of these per-transfer counters.
    pub fn observation(&self) -> Observation {
        self.tracker()
            .map_or_else(Observation::default, |t| t.snapshot(false))
    }

    /// Final accounting includes already read bytes still in cancelled workers.
    /// Call after dropping the transfer and after workers_active() becomes false
    /// for a stable snapshot.
    pub fn finished_observation(&self) -> Observation {
        self.tracker()
            .map_or_else(Observation::default, |t| t.snapshot(true))
    }

    fn enable_observation(&self) {
        self.shared.observation.get_or_init(Arc::default);
    }

    fn tracker(&self) -> Option<&Arc<observation::Tracker>> {
        self.shared.observation.get()
    }

    fn reason(&self, reason: DecisionReason) {
        if let Some(t) = self.tracker() {
            t.set_reason(reason);
        }
    }

    fn first_byte(&self) {
        if let Some(t) = self.tracker() {
            t.first_byte();
        }
    }

    fn record_bytes(&self, bytes: u64, traffic: Option<&Meters>, kind: Upstream) {
        self.upstream_bytes.fetch_add(bytes, Relaxed);
        if let Some(t) = traffic {
            t.upstream_bytes.fetch_add(bytes, Relaxed);
        }
        if let Some(t) = traffic.and_then(|t| t.details.as_ref()) {
            match kind {
                Upstream::Stream => &t.stream_bytes,
                Upstream::Probe => &t.probe_payload_bytes,
                Upstream::Segment { .. } => &t.segment_bytes,
            }
            .fetch_add(bytes, Relaxed);
            if matches!(kind, Upstream::Segment { retry: true }) {
                t.retry_bytes.fetch_add(bytes, Relaxed);
            }
        }
        if let Upstream::Segment { retry } = kind
            && let Some(t) = self.tracker()
        {
            t.segment_bytes.fetch_add(bytes, Relaxed);
            if retry {
                t.retry_bytes.fetch_add(bytes, Relaxed);
            }
        }
        if matches!(kind, Upstream::Probe)
            && let Some(t) = self.tracker()
        {
            t.probe_payload_bytes.fetch_add(bytes, Relaxed);
        }
    }

    fn observe_connection(&self, info: &HttpInfo) {
        // Bound metadata independently of object size even on Connection: close.
        let mut sockets = self.shared.sockets.lock().unwrap();
        let pair = (info.local_addr(), info.remote_addr());
        if sockets.len() < 1024 {
            if sockets.insert(pair) {
                self.connections.fetch_add(1, Relaxed);
            }
        } else if !sockets.contains(&pair) {
            self.connections_capped.store(true, Relaxed);
        }
    }
}

/// Live totals shared by all engines configured with clones of this handle.
/// Each field is sampled independently during serialization.
#[derive(Clone, Default, Debug, serde::Serialize)]
pub struct Traffic {
    /// Response data frames read, including probes and incomplete transfers.
    pub upstream_bytes: Arc<AtomicU64>,
    /// Subset from successfully completed one-byte 206 probes.
    pub probe_bytes: Arc<AtomicU64>,
    /// Upstream send attempts, including probes, retries and failures.
    pub requests: Arc<AtomicU64>,
    /// Segment retries admitted by the per-transfer retry budget.
    pub retries: Arc<AtomicU64>,
    /// Segment responses with HTTP 429 or 503.
    pub rate_limits: Arc<AtomicU64>,
}

/// Additional counters for callers that opt into classified traffic.
#[derive(Clone, Default, Debug, serde::Serialize)]
pub struct TrafficDetails {
    /// Request body data read by the upstream HTTP client.
    pub upstream_upload_bytes: Arc<AtomicU64>,
    /// Response data from ordinary forwarding, including reused probes.
    pub stream_bytes: Arc<AtomicU64>,
    /// Response data read while fetching segments, including retries.
    pub segment_bytes: Arc<AtomicU64>,
    /// Segment response data from repeat attempts.
    pub retry_bytes: Arc<AtomicU64>,
    /// Segment data abandoned before delivery to the body reader or cache.
    pub discarded_segment_bytes: Arc<AtomicU64>,
    /// Data read while validating probe bodies, including incomplete probes.
    pub probe_payload_bytes: Arc<AtomicU64>,
    pub probe_requests: Arc<AtomicU64>,
    /// Segment attempts, including retries.
    pub segment_requests: Arc<AtomicU64>,
    pub retry_requests: Arc<AtomicU64>,
}

#[derive(Clone)]
struct Meters {
    basic: Traffic,
    details: Option<TrafficDetails>,
}

impl std::ops::Deref for Meters {
    type Target = Traffic;
    fn deref(&self) -> &Traffic {
        &self.basic
    }
}

#[derive(Clone)]
pub struct Engine {
    traffic: Option<Meters>,
    share_policy: Option<fn(&HeaderMap) -> Option<()>>,
    cache: Option<Arc<dyn SegmentCache>>,
    config: Config,
    client: Http,
    memory: Arc<Semaphore>,
    global: Arc<Semaphore>,
    hosts: Arc<std::sync::Mutex<std::collections::HashMap<String, std::sync::Weak<Semaphore>>>>,
}

/// The upstream declared trailers before hop-by-hop headers were removed.
#[derive(Clone, Copy)]
pub struct DeclaredTrailers;

fn strip(headers: &mut HeaderMap) {
    let names: Vec<_> = headers
        .get_all(CONNECTION)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .map(|s| s.trim().to_owned())
        .collect();
    for name in names {
        headers.remove(name);
    }
    for name in [
        "connection",
        "proxy-connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
    ] {
        headers.remove(name);
    }
}
fn empty() -> Body {
    Empty::new().map_err(|never| match never {}).boxed_unsync()
}
impl Engine {
    /// Share live counters across transfers without changing per-request stats.
    pub fn with_traffic(mut self, traffic: Traffic) -> Self {
        self.traffic = Some(Meters {
            basic: traffic,
            details: None,
        });
        self
    }

    pub fn with_traffic_details(mut self, basic: Traffic, details: TrafficDetails) -> Self {
        self.traffic = Some(Meters {
            basic,
            details: Some(details),
        });
        self
    }

    /// Install a representation-aware cache only on the intended proxy engine.
    pub fn with_cache(mut self, cache: Arc<dyn SegmentCache>) -> Self {
        self.cache = Some(cache);
        self
    }

    /// Check every contributing segment before publishing a coalesced response.
    pub fn with_share_policy(mut self, policy: fn(&HeaderMap) -> Option<()>) -> Self {
        self.share_policy = Some(policy);
        self
    }

    pub fn config(&self) -> &Config {
        &self.config
    }

    pub fn new(config: Config) -> Result<Self> {
        Self::build(config, UpstreamTrust::Native)
    }

    /// For HTTP forwarding and opaque CONNECT tunnels only. Direct TLS trusts no roots.
    pub fn new_tunnel(config: Config) -> Result<Self> {
        Self::build(config, UpstreamTrust::Tunnel)
    }

    /// Exclude upstream roots matching the DER certificate’s subject and public key.
    pub fn new_excluding_root(config: Config, excluded: &[u8]) -> Result<Self> {
        Self::build(config, UpstreamTrust::Excluding(excluded))
    }

    pub fn validate_config(config: &Config) -> Result<()> {
        ensure!(
            config.segment_size > 0
                && config.segment_size <= 128 * MIB
                && config.window_size >= config.segment_size
                && config.window_size <= 128 * MIB
                && (1..=32).contains(&config.concurrency),
            "invalid segment, window or concurrency limit"
        );
        Ok(())
    }

    fn build(config: Config, trust: UpstreamTrust<'_>) -> Result<Self> {
        Self::validate_config(&config)?;
        let mut http = HttpConnector::new();
        http.enforce_http(false);
        http.set_connect_timeout(Some(Duration::from_secs(10)));
        let builder = HttpsConnectorBuilder::new();
        let builder = match trust {
            UpstreamTrust::Native => builder.with_native_roots()?,
            UpstreamTrust::Tunnel => builder.with_tls_config(
                ClientConfig::builder()
                    .with_root_certificates(RootCertStore::empty())
                    .with_no_client_auth(),
            ),
            UpstreamTrust::Excluding(der) => {
                let native = rustls_native_certs::load_native_certs();
                ensure!(
                    !native.certs.is_empty(),
                    "no native root CA certificates found ({:?})",
                    native.errors
                );
                builder.with_tls_config(upstream_tls(&native.errors, native.certs, der)?)
            }
        };
        let connector = builder.https_or_http().enable_http1().wrap_connector(http);
        let client = Client::builder(TokioExecutor::new())
            .retry_canceled_requests(false)
            .pool_max_idle_per_host(8)
            .build(connector);
        Ok(Self {
            traffic: None,
            share_policy: None,
            cache: None,
            config,
            client,
            memory: Arc::new(Semaphore::new(128 * MIB)),
            global: Arc::new(Semaphore::new(32)),
            hosts: Default::default(),
        })
    }
    fn host_limit(&self, uri: &Uri) -> Arc<Semaphore> {
        let mut hosts = self.hosts.lock().unwrap();
        hosts.retain(|_, v| v.strong_count() > 0);
        let key = uri.host().unwrap_or_default().to_ascii_lowercase();
        if let Some(limit) = hosts.get(&key).and_then(|s| s.upgrade()) {
            return limit;
        }
        let limit = Arc::new(Semaphore::new(8));
        hosts.insert(key, Arc::downgrade(&limit));
        limit
    }
    async fn send(
        &self,
        request: Request<Body>,
        stats: &Stats,
        kind: Upstream,
    ) -> Result<Response<Incoming>> {
        stats.requests.fetch_add(1, Relaxed);
        if let Upstream::Segment { retry: false } = kind
            && let Some(t) = stats.tracker()
        {
            t.segments.fetch_add(1, Relaxed);
        }
        if let Some(t) = &self.traffic {
            t.requests.fetch_add(1, Relaxed);
        }
        if let Some(t) = self.traffic.as_ref().and_then(|t| t.details.as_ref()) {
            match kind {
                Upstream::Probe => {
                    t.probe_requests.fetch_add(1, Relaxed);
                }
                Upstream::Segment { retry } => {
                    t.segment_requests.fetch_add(1, Relaxed);
                    if retry {
                        t.retry_requests.fetch_add(1, Relaxed);
                    }
                }
                Upstream::Stream => {}
            }
        }
        let mut response = if request.body().is_end_stream() {
            timeout(Duration::from_secs(30), self.client.request(request)).await??
        } else {
            let (progress, updates) = tokio::sync::watch::channel(());
            let upload = self
                .traffic
                .as_ref()
                .and_then(|t| t.details.as_ref())
                .map(|t| t.upstream_upload_bytes.clone());
            let worker = stats.worker();
            let stats = stats.shared.clone();
            let request = request.map(|body| {
                body.map_frame(move |frame| {
                    let _keep_worker = &worker;
                    progress.send_replace(());
                    if let Some(data) = frame.data_ref() {
                        let bytes = data.len() as u64;
                        stats.upload_bytes.fetch_add(bytes, Relaxed);
                        if let Some(counter) = &upload {
                            counter.fetch_add(bytes, Relaxed);
                        }
                    }
                    frame
                })
                .boxed_unsync()
            });
            await_headers(self.client.request(request), updates).await??
        };
        if let Some(info) = response.extensions().get::<HttpInfo>() {
            stats.observe_connection(info);
        }
        if response.headers().contains_key(TRAILER) {
            response.extensions_mut().insert(DeclaredTrailers);
        }
        strip(response.headers_mut());
        Ok(response)
    }
    async fn request(
        &self,
        uri: &Uri,
        headers: HeaderMap,
        stats: &Stats,
        kind: Upstream,
    ) -> Result<Response<Incoming>> {
        let mut req = Request::get(uri).body(empty())?;
        *req.headers_mut() = headers;
        self.send(req, stats, kind).await
    }
    pub async fn forward(&self, req: Request<Incoming>) -> Result<Response<Body>> {
        self.forward_inner(req, Stats::default()).await
    }

    /// Pass a clone of fresh counters to observe forwarding before headers or after failure.
    pub async fn forward_tracked(
        &self,
        req: Request<Incoming>,
        stats: Stats,
    ) -> Result<Response<Body>> {
        stats.enable_observation();
        self.forward_inner(req, stats).await
    }

    async fn forward_inner(
        &self,
        mut req: Request<Incoming>,
        mut stats: Stats,
    ) -> Result<Response<Body>> {
        strip(req.headers_mut());
        req.headers_mut().remove(HOST);
        if req.method() == Method::GET && req.body().is_end_stream() {
            return self
                .get_inner(req.uri().clone(), req.headers().clone(), stats, None)
                .await;
        }
        if self.traffic.is_some() {
            stats.enable_observation();
        }
        stats.decision = "passthrough";
        stats.reason(if !self.config.accelerate {
            DecisionReason::Disabled
        } else if req.method() != Method::GET {
            DecisionReason::Method
        } else {
            DecisionReason::RequestBody
        });
        let response = self
            .send(
                req.map(|b| b.map_err(Into::into).boxed_unsync()),
                &stats,
                Upstream::Stream,
            )
            .await?;
        Ok(plain(response, stats, self.traffic.clone()))
    }
    pub async fn get(&self, uri: Uri, headers: HeaderMap) -> Result<Response<Body>> {
        self.get_inner(uri, headers, Stats::default(), None).await
    }

    /// Pass a clone of fresh counters to observe progress before response headers
    /// or after failure. The response extensions carry the final decision.
    pub async fn get_tracked(
        &self,
        uri: Uri,
        headers: HeaderMap,
        stats: Stats,
    ) -> Result<Response<Body>> {
        stats.enable_observation();
        self.get_inner(uri, headers, stats, None).await
    }

    /// Only a matching probe may turn a full GET into a suffix 206.
    /// Otherwise the caller receives the ordinary full response.
    pub async fn get_resuming(
        &self,
        uri: Uri,
        headers: HeaderMap,
        stats: Stats,
        prefix: Option<Prefix>,
    ) -> Result<Response<Body>> {
        stats.enable_observation();
        self.get_inner(uri, headers, stats, prefix).await
    }

    async fn get_inner(
        &self,
        uri: Uri,
        mut headers: HeaderMap,
        mut stats: Stats,
        prefix: Option<Prefix>,
    ) -> Result<Response<Body>> {
        use DecisionReason::*;

        ensure!(
            prefix.is_none() || !headers.contains_key(RANGE),
            "resume requires a full GET"
        );
        strip(&mut headers);
        headers.remove(HOST);
        if self.traffic.is_some() {
            stats.enable_observation();
        }
        stats.decision = "passthrough";
        let reason = if !self.config.accelerate {
            Some(Disabled)
        } else {
            range::ineligible_reason(&headers)
        };
        if let Some(reason) = reason {
            stats.reason(reason);
        } else {
            let mut probe = headers.clone();
            probe.insert(RANGE, HeaderValue::from_static("bytes=0-0"));
            probe.insert(ACCEPT_ENCODING, HeaderValue::from_static("identity"));
            let changed = probe != headers;
            let probing = stats.shared.observation.get().map(|t| t.probe());
            let response = self
                .request(&uri, probe, &stats, Upstream::Probe)
                .await
                .inspect_err(|_| stats.reason(ProbeFailed))?;
            if response.status() == 206 {
                let (parts, body) = response.into_parts();
                // A valid probe costs a byte even when a missing or weak
                // validator disqualifies the object from parallel reading.
                stats.decision = "ineligible_object";
                if let Some(size) = range::payload_size(&parts.headers, 0..1) {
                    let mut byte = Vec::new();
                    let complete = transfer::read(body, &mut byte, 1, |bytes| {
                        stats.record_bytes(bytes, self.traffic.as_ref(), Upstream::Probe);
                    })
                    .await
                    .inspect_err(|_| stats.reason(ProbeFailed))?;
                    if !complete {
                        stats.reason(ProbeFailed);
                        anyhow::bail!("short probe");
                    }
                    drop(probing);
                    stats.probe_bytes.store(1, Relaxed);
                    if let Some(t) = &self.traffic {
                        t.probe_bytes.fetch_add(1, Relaxed);
                    }
                    let trailers = (self.share_policy.is_some() || self.cache.is_some())
                        && parts.extensions.get::<DeclaredTrailers>().is_some();
                    let validator = range::validator(&parts.headers);
                    if !trailers && let Ok(tag) = validator {
                        stats.decision = "below_threshold_or_unsatisfiable";
                        if let Some(p) = prefix
                            && p.total == size
                            && p.etag == tag
                            && p.bytes > 0
                            && p.bytes < size
                        {
                            headers.insert(RANGE, format!("bytes={}-", p.bytes).parse()?);
                            stats.decision = "parallel";
                            return self
                                .parallel(
                                    uri,
                                    headers,
                                    parts.headers,
                                    p.bytes..size,
                                    (size, tag),
                                    stats,
                                )
                                .await;
                        }
                        let span = range::resolve(&headers, size);
                        if let Some(span) = span.clone()
                            && (span.end - span.start >= self.config.threshold
                                || (size >= self.config.threshold
                                    && self.cache.as_ref().is_some_and(|c| {
                                        c.key(&uri, &headers, &parts.headers, size).is_some()
                                    })))
                        {
                            stats.decision = "parallel";
                            return self
                                .parallel(uri, headers, parts.headers, span, (size, tag), stats)
                                .await;
                        }
                        stats.reason(if span.is_some() {
                            BelowThreshold
                        } else {
                            RequestRange
                        });
                    } else {
                        stats.reason(validator.err().unwrap_or(IncompatibleResponse));
                    }
                } else {
                    stats.reason(IncompatibleResponse);
                }
            } else {
                drop(probing);
                let status = response.status().as_u16();
                stats.reason(match status {
                    200 => RangeUnsupported,
                    416 if range::unsatisfied_size(response.headers()) == Some(0) => EmptyObject,
                    429 | 503 => OriginLimited,
                    _ => IncompatibleResponse,
                });
                if !(changed && matches!(status, 400 | 406 | 416))
                    && !(status == 200 && headers.contains_key(RANGE))
                {
                    stats.decision = "probe_reused";
                    return Ok(plain(response, stats, self.traffic.clone()));
                }
            }
        }
        let response = self
            .request(&uri, headers, &stats, Upstream::Stream)
            .await?;
        Ok(plain(response, stats, self.traffic.clone()))
    }
}

// A dropped upload sender starts the final header wait. An early response
// can complete even while the request body is still being polled.
async fn await_headers<T>(
    response: impl Future<Output = T>,
    mut updates: tokio::sync::watch::Receiver<()>,
) -> Result<T> {
    let mut response = std::pin::pin!(response);
    let idle = Duration::from_secs(30);
    loop {
        tokio::select! {
            result = &mut response => return Ok(result),
            update = timeout(idle, updates.changed()) => {
                if update?.is_err() {
                    return Ok(timeout(idle, response).await?);
                }
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn progressing_upload_can_outlast_header_timeout() {
    let (tx, rx) = tokio::sync::watch::channel(());
    let origin = async move {
        for _ in 0..3 {
            tokio::time::sleep(Duration::from_secs(20)).await;
            tx.send_replace(());
        }
        drop(tx);
        tokio::time::sleep(Duration::from_secs(20)).await;
    };
    await_headers(origin, rx).await.unwrap();
}

fn plain(
    mut response: Response<Incoming>,
    stats: Stats,
    traffic: Option<Meters>,
) -> Response<Body> {
    response.extensions_mut().insert(stats.clone());
    response.map(|mut incoming| {
        let stream = async_stream::try_stream! {
            while let Some(frame) = timeout(Duration::from_secs(30), incoming.frame()).await? {
                let frame = frame?;
                if let Some(data) = frame.data_ref() {
                    stats.record_bytes(data.len() as u64, traffic.as_ref(), Upstream::Stream);
                    if !data.is_empty() {
                        stats.first_byte();
                    }
                }
                yield frame;
            }
        };
        StreamBody::new(stream).boxed_unsync()
    })
}

#[cfg(test)]
mod upstream_tests {
    use super::*;
    use tokio_rustls::{TlsAcceptor, TlsConnector, rustls::ServerConfig};

    #[tokio::test]
    async fn send_counts_upload_data_frames() {
        use hyper::body::Frame;
        use tokio::{
            io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
            net::TcpListener,
        };

        let traffic = Traffic::default();
        let details = TrafficDetails::default();
        let engine = Engine::new_tunnel(Config::default())
            .unwrap()
            .with_traffic_details(traffic.clone(), details.clone());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (release, wait) = tokio::sync::oneshot::channel();
        let body = async_stream::try_stream! {
            yield Frame::data(Bytes::from_static(b"a"));
            wait.await?;
            yield Frame::data(Bytes::from_static(b"bc"));
        };
        let request = Request::post(format!("http://{}/file", listener.local_addr().unwrap()))
            .header(CONTENT_LENGTH, 3)
            .body(StreamBody::new(body).boxed_unsync())
            .unwrap();
        let stats = Stats::default();
        let receive = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut socket = BufReader::new(socket);
            let mut line = Vec::new();
            while socket.read_until(b'\n', &mut line).await.unwrap() > 0 && line != b"\r\n" {
                line.clear();
            }
            let mut data = [0; 3];
            socket.read_exact(&mut data[..1]).await.unwrap();
            socket
                .get_mut()
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\n")
                .await
                .unwrap();
            socket.read_exact(&mut data[1..]).await.unwrap();
            assert_eq!(&data, b"abc");
            socket.get_mut().write_all(b"x").await.unwrap();
        });
        timeout(Duration::from_secs(5), async {
            let response = engine
                .send(request, &stats, Upstream::Stream)
                .await
                .unwrap();
            assert_eq!(response.status(), 200);
            assert!(stats.workers_active());
            assert_eq!(stats.upload_bytes(), 1);
            release.send(()).unwrap();
            assert_eq!(
                response.into_body().collect().await.unwrap().to_bytes(),
                "x"
            );
            receive.await.unwrap();
            while stats.workers_active() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(stats.upload_bytes(), 3);
        assert_eq!(details.upstream_upload_bytes.load(Relaxed), 3);
        assert_eq!(traffic.upstream_bytes.load(Relaxed), 0);
    }

    #[test]
    fn invalid_der_requires_a_usable_upstream_root() {
        let local = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        let cert = local.cert.der();
        let invalid = CertificateDer::from(vec![0]);
        assert!(upstream_tls(&[], vec![cert.clone()], &invalid).is_err());
        assert!(upstream_tls(&[], vec![invalid.clone()], cert).is_err());
        assert!(upstream_tls(&[], vec![invalid.clone(), cert.clone()], cert).is_err());
        let other = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        assert!(upstream_tls(&[], vec![invalid, other.cert.der().clone()], cert).is_ok());
    }

    #[test]
    fn partial_native_load_requires_a_remaining_root() {
        let local = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        let cert = local.cert.der();
        let errors = [rustls_native_certs::Error {
            context: "missing upstream bundle",
            kind: rustls_native_certs::ErrorKind::Os("load failed".into()),
        }];
        let err = upstream_tls(&errors, vec![cert.clone()], cert).unwrap_err();
        assert!(err.to_string().contains("missing upstream bundle"));
        assert!(upstream_tls(&[], vec![cert.clone()], cert).is_ok());
        let other = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        assert!(upstream_tls(&errors, vec![cert.clone(), other.cert.der().clone()], cert).is_ok());
    }

    #[test]
    fn config_validation_matches_engine_construction() {
        let mut config = Config::default();
        Engine::validate_config(&config).unwrap();
        Engine::new_tunnel(config.clone()).unwrap();
        config.concurrency = 0;
        assert!(Engine::new_tunnel(config.clone()).is_err());
        assert!(Engine::validate_config(&config).is_err());
        assert!(Engine::new(config).is_err());
    }

    #[tokio::test]
    async fn excluded_root_is_never_trusted_even_when_it_is_the_only_root() {
        let server = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        let cert = server.cert.der().clone();
        let other = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        let other = other.cert.der().clone();
        let mut params = rcgen::CertificateParams::new(vec!["localhost".into()]).unwrap();
        params.serial_number = Some(42_u64.into());
        let renewed = params.self_signed(&server.signing_key).unwrap();
        assert_ne!(renewed.der(), &cert);
        let config = ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(
                vec![cert.clone()],
                server.signing_key.serialize_der().try_into().unwrap(),
            )
            .unwrap();
        let acceptor = TlsAcceptor::from(Arc::new(config));
        for (roots, excluded, trusted) in [
            (vec![cert.clone()], &cert, false),
            (vec![cert.clone()], renewed.der(), false),
            (
                vec![cert.clone(), other.clone(), cert.clone()],
                &cert,
                false,
            ),
            (vec![cert.clone(), other.clone()], &other, true),
        ] {
            let client = TlsConnector::from(Arc::new(upstream_tls(&[], roots, excluded).unwrap()));
            let (a, b) = tokio::io::duplex(16384);
            let (result, _) = tokio::join!(
                client.connect("localhost".try_into().unwrap(), a),
                acceptor.accept(b)
            );
            assert_eq!(result.is_ok(), trusted);
        }
    }
}
