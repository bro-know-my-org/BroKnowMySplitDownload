//! Ordered, bounded HTTP range transfers. Drop the response body to cancel.
mod adaptive;
mod range;
mod transfer;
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
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::Duration,
};
use tokio::{sync::Semaphore, time::timeout};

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
            threshold: 16 << 20,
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
    sockets: Arc<std::sync::Mutex<std::collections::HashSet<SocketPair>>>,
    pub decision: &'static str,
}

type SocketPair = (std::net::SocketAddr, std::net::SocketAddr);

impl Stats {
    fn record_bytes(&self, bytes: u64, traffic: Option<&Traffic>) {
        self.upstream_bytes.fetch_add(bytes, Relaxed);
        if let Some(t) = traffic {
            t.upstream_bytes.fetch_add(bytes, Relaxed);
        }
    }

    fn observe_connection(&self, info: &HttpInfo) {
        // Bound metadata independently of object size even on Connection: close.
        let mut sockets = self.sockets.lock().unwrap();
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

#[derive(Clone)]
pub struct Engine {
    traffic: Option<Traffic>,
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
        self.traffic = Some(traffic);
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
        ensure!(
            config.segment_size > 0
                && config.segment_size <= 128 * MIB
                && config.window_size >= config.segment_size
                && config.window_size <= 128 * MIB
                && (1..=32).contains(&config.concurrency),
            "invalid segment, window or concurrency limit"
        );
        let mut http = HttpConnector::new();
        http.enforce_http(false);
        http.set_connect_timeout(Some(Duration::from_secs(10)));
        let connector = HttpsConnectorBuilder::new()
            .with_native_roots()?
            .https_or_http()
            .enable_http1()
            .wrap_connector(http);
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
    async fn send(&self, request: Request<Body>, stats: &Stats) -> Result<Response<Incoming>> {
        stats.requests.fetch_add(1, Relaxed);
        if let Some(t) = &self.traffic {
            t.requests.fetch_add(1, Relaxed);
        }
        let mut response = if request.body().is_end_stream() {
            timeout(Duration::from_secs(30), self.client.request(request)).await??
        } else {
            let (progress, updates) = tokio::sync::watch::channel(());
            let request = request.map(|body| {
                body.map_frame(move |frame| {
                    progress.send_replace(());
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
    ) -> Result<Response<Incoming>> {
        let mut req = Request::get(uri).body(empty())?;
        *req.headers_mut() = headers;
        self.send(req, stats).await
    }
    pub async fn forward(&self, mut req: Request<Incoming>) -> Result<Response<Body>> {
        strip(req.headers_mut());
        req.headers_mut().remove(HOST);
        if req.method() == Method::GET && req.body().is_end_stream() {
            return self.get(req.uri().clone(), req.headers().clone()).await;
        }
        let stats = Stats {
            decision: "passthrough",
            ..Default::default()
        };
        let response = self
            .send(req.map(|b| b.map_err(Into::into).boxed_unsync()), &stats)
            .await?;
        Ok(plain(response, stats, self.traffic.clone()))
    }
    pub async fn get(&self, uri: Uri, headers: HeaderMap) -> Result<Response<Body>> {
        self.get_tracked(uri, headers, Stats::default()).await
    }

    /// Pass a clone of fresh counters to observe progress before response headers
    /// or after failure. The response extensions carry the final decision.
    pub async fn get_tracked(
        &self,
        uri: Uri,
        headers: HeaderMap,
        stats: Stats,
    ) -> Result<Response<Body>> {
        self.get_resuming(uri, headers, stats, None).await
    }

    /// Only a matching probe may turn a full GET into a suffix 206.
    /// Otherwise the caller receives the ordinary full response.
    pub async fn get_resuming(
        &self,
        uri: Uri,
        mut headers: HeaderMap,
        mut stats: Stats,
        prefix: Option<Prefix>,
    ) -> Result<Response<Body>> {
        ensure!(
            prefix.is_none() || !headers.contains_key(RANGE),
            "resume requires a full GET"
        );
        strip(&mut headers);
        headers.remove(HOST);
        stats.decision = "passthrough";
        if self.config.accelerate && range::eligible(&headers) {
            let mut probe = headers.clone();
            probe.insert(RANGE, HeaderValue::from_static("bytes=0-0"));
            probe.insert(ACCEPT_ENCODING, HeaderValue::from_static("identity"));
            let changed = probe != headers;
            let response = self.request(&uri, probe, &stats).await?;
            if response.status() == 206 {
                let (parts, body) = response.into_parts();
                // A valid probe costs a byte even when a missing or weak
                // validator disqualifies the object from parallel reading.
                stats.decision = "ineligible_object";
                if let Some(size) = range::payload_size(&parts.headers, 0..1) {
                    let mut byte = Vec::new();
                    ensure!(
                        transfer::read(body, &mut byte, 1, &stats, self.traffic.as_ref()).await?,
                        "short probe"
                    );
                    stats.probe_bytes.store(1, Relaxed);
                    if let Some(t) = &self.traffic {
                        t.probe_bytes.fetch_add(1, Relaxed);
                    }
                    if let Some(tag) = range::strong_etag(&parts.headers)
                        && ((self.share_policy.is_none() && self.cache.is_none())
                            || parts.extensions.get::<DeclaredTrailers>().is_none())
                    {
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
                        if let Some(span) = range::resolve(&headers, size)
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
                    }
                }
            } else if !(changed && matches!(response.status().as_u16(), 400 | 406 | 416))
                && !(response.status() == 200 && headers.contains_key(RANGE))
            {
                stats.decision = "probe_reused";
                return Ok(plain(response, stats, self.traffic.clone()));
            }
        }
        let response = self.request(&uri, headers, &stats).await?;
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
    traffic: Option<Traffic>,
) -> Response<Body> {
    response.extensions_mut().insert(stats.clone());
    response.map(|mut incoming| {
        let stream = async_stream::try_stream! {
            while let Some(frame) = timeout(Duration::from_secs(30), incoming.frame()).await? {
                let frame = frame?;
                if let Some(data) = frame.data_ref() {
                    stats.record_bytes(data.len() as u64, traffic.as_ref());
                }
                yield frame;
            }
        };
        StreamBody::new(stream).boxed_unsync()
    })
}
