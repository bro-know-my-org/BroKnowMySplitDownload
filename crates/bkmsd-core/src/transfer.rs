use super::*;
use anyhow::bail;
use futures_util::StreamExt;
use hyper::body::Frame;
use std::{collections::VecDeque, ops::Range};
use tokio::time::{Instant, sleep_until};
use tokio::{sync::OwnedSemaphorePermit, time::sleep};
use tokio_util::task::AbortOnDropHandle;

fn interrupted(err: &anyhow::Error) -> bool {
    err.chain().any(|cause| {
        cause.downcast_ref::<std::io::Error>().is_some_and(|e| {
            matches!(
                e.kind(),
                std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::ConnectionAborted
                    | std::io::ErrorKind::TimedOut
                    | std::io::ErrorKind::UnexpectedEof
            )
        })
    })
}

#[derive(Debug)]
struct OversizedPayload;

impl std::fmt::Display for OversizedPayload {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.write_str("oversized segment")
    }
}

impl std::error::Error for OversizedPayload {}

// A short body can be resumed. Once the payload is full, only framing may
// remain. Failure in that phase must never cause a replay.
pub(super) async fn read(
    mut body: Incoming,
    buf: &mut Vec<u8>,
    target: usize,
    mut record_bytes: impl FnMut(u64),
) -> Result<bool> {
    loop {
        let finalizing = buf.len() == target;
        let deadline = Duration::from_secs(if finalizing { 5 } else { 30 });
        match timeout(deadline, body.frame()).await {
            Ok(None) => return Ok(finalizing),
            Ok(Some(Ok(frame))) => {
                if let Ok(data) = frame.into_data() {
                    record_bytes(data.len() as u64);
                    ensure!(data.len() <= target - buf.len(), OversizedPayload);
                    buf.extend_from_slice(&data);
                }
            }
            _ if finalizing => bail!("incomplete HTTP framing after full payload"),
            Err(_) => return Ok(false),
            Ok(Some(Err(error))) => {
                let error = anyhow::Error::new(error);
                if interrupted(&error) {
                    return Ok(false);
                }
                return Err(error);
            }
        }
    }
}

pub type SegmentFuture<'a, T> = futures_util::future::BoxFuture<'a, Result<T>>;

/// Fetch a validated gap without recursively entering the cache. The boolean
/// indicates whether every contributing response permits storage.
pub trait SegmentSource: Sync {
    /// Complete downstream request before segmentation, if available.
    fn request_span(&self) -> Option<Range<u64>> {
        None
    }

    fn fetch_gap(&self, span: Range<u64>) -> SegmentFuture<'_, (Bytes, bool)>;
}

pub trait SegmentCache: Send + Sync {
    fn key(&self, uri: &Uri, request: &HeaderMap, probe: &HeaderMap, total: u64) -> Option<String>;
    fn allows(&self, response: &HeaderMap) -> bool;
    fn read<'a>(
        &'a self,
        key: &'a str,
        span: Range<u64>,
        source: &'a dyn SegmentSource,
    ) -> SegmentFuture<'a, Bytes>;
}

struct Plan {
    request_span: Range<u64>,
    cache_key: Option<String>,
    engine: Engine,
    uri: Uri,
    headers: HeaderMap,
    snapshot: (u64, HeaderValue),
    host: Arc<Semaphore>,
    resume_at: std::sync::Mutex<Option<Instant>>,
    stats: Stats,
}

// The engine owns the credit through reordering and first-frame staging.
// Consumers can retain delivered frames (e.g. BodyExt::collect), so they
// must not have to release previous frames to obtain the next one.
struct Segment {
    bytes: Bytes,
    shareable: bool,
    pending: Option<PendingSegmentBytes>,
    _credit: OwnedSemaphorePermit,
    _worker: Option<Worker>,
}

impl Segment {
    fn into_frame(self) -> Frame<Bytes> {
        if let Some(mut pending) = self.pending {
            pending.accept();
        }
        Frame::data(self.bytes)
    }
}

// Unvalidated bytes and out-of-order buffers can both be abandoned. A short
// read retains the same guard while retries append to its validated prefix.
struct PendingSegmentBytes {
    tracker: Arc<observation::Tracker>,
    traffic: Option<Arc<AtomicU64>>,
    bytes: u64,
}

impl PendingSegmentBytes {
    fn accept(&mut self) {
        self.tracker
            .accepted_segment_bytes
            .fetch_add(self.bytes, Relaxed);
        self.bytes = 0;
    }
}

impl Drop for PendingSegmentBytes {
    fn drop(&mut self) {
        if self.bytes != 0 {
            self.tracker
                .discarded_segment_bytes
                .fetch_add(self.bytes, Relaxed);
            if let Some(total) = &self.traffic {
                total.fetch_add(self.bytes, Relaxed);
            }
        }
    }
}

impl SegmentSource for Plan {
    fn request_span(&self) -> Option<Range<u64>> {
        Some(self.request_span.clone())
    }

    fn fetch_gap(&self, span: Range<u64>) -> SegmentFuture<'_, (Bytes, bool)> {
        Box::pin(async move {
            let (bytes, shareable, pending) = self.network(span).await?;
            // The cache owns validated bytes once it receives a gap.
            if let Some(mut pending) = pending {
                pending.accept();
            }
            Ok((bytes, shareable))
        })
    }
}

impl Plan {
    async fn fetch(
        self: Arc<Self>,
        span: Range<u64>,
        permit: OwnedSemaphorePermit,
    ) -> Result<Segment> {
        let len = span.end - span.start;
        let (bytes, shareable, pending) = match (&self.engine.cache, &self.cache_key) {
            (Some(cache), Some(key)) => (cache.read(key, span, self.as_ref()).await?, true, None),
            _ => self.network(span).await?,
        };
        ensure!(bytes.len() as u64 == len, "invalid cached segment length");
        Ok(Segment {
            bytes,
            shareable,
            pending,
            _credit: permit,
            _worker: None,
        })
    }

    async fn network(
        &self,
        span: Range<u64>,
    ) -> Result<(Bytes, bool, Option<PendingSegmentBytes>)> {
        let mut storable = true;
        let len = (span.end - span.start) as usize;
        let mut data = Vec::with_capacity(len);
        let traffic = self.engine.traffic.as_ref();
        let tracker = self.stats.tracker();
        let mut pending = tracker.map(|t| PendingSegmentBytes {
            tracker: t.clone(),
            traffic: traffic
                .and_then(|t| t.details.as_ref())
                .map(|t| t.discarded_segment_bytes.clone()),
            bytes: 0,
        });
        for attempt in 0..3 {
            if attempt > 0 {
                sleep(Duration::from_millis(250 << (attempt - 1))).await;
            }
            let start = span.start + data.len() as u64;
            let mut headers = self.headers.clone();
            headers.insert(RANGE, format!("bytes={start}-{}", span.end - 1).parse()?);
            // Recheck after permit acquisition in case another segment saw 429.
            let (_host, _global) = loop {
                let host = self.host.acquire().await?;
                let global = self.engine.global.acquire().await?;
                let until = self
                    .resume_at
                    .lock()
                    .unwrap()
                    .ok_or_else(|| anyhow::anyhow!("plan stopped by Retry-After policy"))?;
                if until <= Instant::now() {
                    break (host, global);
                }
                drop((host, global));
                sleep_until(until).await;
            };
            if attempt > 0 {
                self.stats
                    .retries
                    .try_update(Relaxed, Relaxed, |n| (n < 16).then_some(n + 1))
                    .map_err(|_| anyhow::anyhow!("task retry budget exhausted"))?;
                if let Some(t) = traffic {
                    t.retries.fetch_add(1, Relaxed);
                }
            }
            let kind = Upstream::Segment { retry: attempt > 0 };
            let _active = tracker.map(|t| t.segment_attempt());
            let response = match self
                .engine
                .request(&self.uri, headers, &self.stats, kind)
                .await
            {
                Ok(response) => response,
                Err(err)
                    if attempt < 2
                        && (err.is::<tokio::time::error::Elapsed>() || interrupted(&err)) =>
                {
                    continue;
                }
                Err(err) => return Err(err),
            };
            if matches!(response.status().as_u16(), 429 | 503) {
                self.stats.reason(DecisionReason::OriginLimited);
                self.stats.rate_limits.fetch_add(1, Relaxed);
                if let Some(t) = traffic {
                    t.rate_limits.fetch_add(1, Relaxed);
                }
                let delay = response.headers().get(RETRY_AFTER).map_or(Some(1), |v| {
                    v.to_str().ok()?.parse::<u64>().ok().filter(|&n| n <= 5)
                });
                let mut until = self.resume_at.lock().unwrap();
                *until = until
                    .zip(delay)
                    .map(|(old, secs)| old.max(Instant::now() + Duration::from_secs(secs)));
                ensure!(until.is_some(), "Retry-After exceeds retry policy");
                ensure!(attempt < 2, "upstream unavailable: {}", response.status());
                continue;
            }
            if response.status() != 206 {
                self.stats.reason(DecisionReason::IncompatibleResponse);
                bail!("expected partial content, got {}", response.status());
            }
            if range::validate(response.headers(), start..span.end).as_ref() != Some(&self.snapshot)
            {
                self.stats.reason(DecisionReason::IncompatibleResponse);
                bail!("invalid segment metadata or changed representation");
            }
            storable &= response.extensions().get::<DeclaredTrailers>().is_none();
            if let Some(cache) = &self.engine.cache {
                storable &= cache.allows(response.headers());
            }
            if let Some(policy) = self.engine.share_policy {
                storable &= policy(response.headers()).is_some();
            }
            if read(response.into_body(), &mut data, len, |bytes| {
                self.stats.record_bytes(bytes, traffic, kind);
                if let Some(pending) = &mut pending {
                    pending.bytes += bytes;
                }
            })
            .await
            .inspect_err(|error| {
                if error.is::<OversizedPayload>() {
                    self.stats.reason(DecisionReason::IncompatibleResponse);
                }
            })? {
                return Ok((data.into(), storable, pending));
            }
        }
        bail!("segment retry limit reached")
    }

    fn ordered(
        self: Arc<Self>,
        mut span: Range<u64>,
    ) -> impl futures_util::Stream<Item = Result<Segment>> + Send {
        async_stream::try_stream! {
            let cfg = &self.engine.config;
            let limit = cfg.concurrency.min(cfg.window_size / cfg.segment_size);
            let mut control = cfg.adaptive.then(adaptive::Controller::new);
            let mut width = if cfg.progressive || cfg.adaptive { limit.min(2) } else { limit };
            let start = span.start;
            let mut delivered = 0u64;
            let mut queue = VecDeque::new();
            while !span.is_empty() || !queue.is_empty() {
                if !span.is_empty() {
                    let previous = self.stats.current_width.swap(width as u64, Relaxed);
                    self.stats.peak_width.fetch_max(width as u64, Relaxed);
                    if previous != 0 && previous != width as u64 {
                        self.stats.width_changes.fetch_add(1, Relaxed);
                    }
                }
                while !span.is_empty() && queue.len() < width {
                    let size = if cfg.progressive && span.start == start {
                        cfg.segment_size.min(256 * 1024)
                    } else {
                        cfg.segment_size
                    };
                    let mut end = span.end.min(span.start.saturating_add(size as u64));
                    if self.cache_key.is_some() {
                        // All requests for the same byte must use the same reservation.
                        let block = cfg.segment_size as u64;
                        end = end.min(span.start.saturating_add(block - span.start % block));
                    }
                    let len = (end - span.start) as u32;
                    let memory = self.engine.memory.clone();
                    // Never block the consumer of the head on later reservations.
                    let permit = if queue.is_empty() {
                        memory.acquire_many_owned(len).await?
                    } else if let Ok(p) = memory.try_acquire_many_owned(len) {
                        p
                    } else {
                        break;
                    };
                    let worker = self.stats.worker();
                    let task = self.clone().fetch(span.start..end, permit);
                    queue.push_back(AbortOnDropHandle::new(tokio::spawn(async move {
                        task.await.map(|mut segment| {
                            segment._worker = Some(worker);
                            segment
                        })
                    })));
                    span.start = end;
                }
                if let Some(head) = queue.pop_front() {
                    let segment = head.await??;
                    let len = segment.bytes.len() as u64;
                    delivered += len;
                    self.stats.first_byte();
                    yield segment;
                    // This resumes only on the next poll, never on worker completion.
                    // A tiny first frame alone should not open the whole window.
                    if let Some(c) = &mut control {
                        width = c.observe(width, limit.min(8), len, self.stats.retries.load(Relaxed));
                    } else if width < limit && delivered >= cfg.segment_size as u64 {
                        width = limit.min(if width == 2 { 3 } else { width * 2 });
                    }
                }
            }
        }
    }
}

/// Response extension for callers that opt into segment sharing checks.
#[derive(Clone)]
pub struct Sharing {
    allowed: Arc<std::sync::atomic::AtomicBool>,
    plan: Arc<Plan>,
}

impl Sharing {
    /// Check after each frame, before forwarding it to other readers.
    pub fn allowed(&self) -> bool {
        self.allowed.load(Relaxed)
    }

    /// Continue one reader from an absolute offset under the same If-Match.
    pub fn private_suffix(&self, offset: u64) -> Body {
        self.private_suffix_inner(offset, Stats::default())
    }

    pub fn private_suffix_tracked(&self, offset: u64, stats: Stats) -> Body {
        stats.enable_observation();
        self.private_suffix_inner(offset, stats)
    }

    fn private_suffix_inner(&self, offset: u64, stats: Stats) -> Body {
        let original = &self.plan;
        let span = offset.max(original.request_span.start)..original.request_span.end;
        let plan = Arc::new(Plan {
            request_span: span.clone(),
            cache_key: None,
            engine: original.engine.clone(),
            uri: original.uri.clone(),
            headers: original.headers.clone(),
            snapshot: original.snapshot.clone(),
            host: original.host.clone(),
            resume_at: std::sync::Mutex::new(Some(Instant::now())),
            stats,
        });
        if plan.engine.traffic.is_some() {
            plan.stats.enable_observation();
        }
        let stream = plan
            .ordered(span)
            .map(|segment| segment.map(Segment::into_frame));
        StreamBody::new(stream).boxed_unsync()
    }
}

impl Engine {
    pub(super) async fn parallel(
        &self,
        uri: Uri,
        mut headers: HeaderMap,
        mut meta: HeaderMap,
        span: Range<u64>,
        snapshot: (u64, HeaderValue),
        stats: Stats,
    ) -> Result<Response<Body>> {
        let cache_key = self
            .cache
            .as_ref()
            .filter(|_| self.share_policy.is_none())
            .and_then(|c| c.key(&uri, &headers, &meta, snapshot.0));
        let partial = headers.contains_key(RANGE);
        headers.insert(ACCEPT_ENCODING, HeaderValue::from_static("identity"));
        headers.insert(IF_MATCH, snapshot.1.clone());
        let total = snapshot.0;
        let plan = Arc::new(Plan {
            request_span: span.clone(),
            cache_key,
            engine: self.clone(),
            host: self.host_limit(&uri),
            resume_at: std::sync::Mutex::new(Some(Instant::now())),
            uri,
            headers,
            snapshot,
            stats: stats.clone(),
        });
        let mut stream = Box::pin(plan.clone().ordered(span.clone()));
        let first = stream
            .next()
            .await
            .ok_or_else(|| anyhow::anyhow!("empty transfer"))??;
        stats.first_byte();
        let sharing = self.share_policy.map(|policy| Sharing {
            allowed: Arc::new((policy(&meta).is_some() && first.shareable).into()),
            plan,
        });
        let gate = sharing.clone();
        let output = futures_util::stream::once(async move { Ok(first) })
            .chain(stream)
            .map(move |data| {
                data.map(|segment| {
                    if !segment.shareable
                        && let Some(gate) = &gate
                    {
                        gate.allowed.store(false, Relaxed);
                    }
                    segment.into_frame()
                })
            });
        let mut response = Response::new(StreamBody::new(output).boxed_unsync());
        for name in [
            "content-range",
            "content-md5",
            "digest",
            "content-digest",
            "trailer",
        ] {
            meta.remove(name);
        }
        if partial {
            *response.status_mut() = http::StatusCode::PARTIAL_CONTENT;
            meta.insert(
                CONTENT_RANGE,
                format!("bytes {}-{}/{total}", span.start, span.end - 1).parse()?,
            );
        }
        meta.insert(CONTENT_LENGTH, (span.end - span.start).into());
        meta.insert(ACCEPT_RANGES, HeaderValue::from_static("bytes"));
        *response.headers_mut() = meta;
        if let Some(sharing) = sharing {
            response.extensions_mut().insert(sharing);
        }
        response.extensions_mut().insert(stats);
        Ok(response)
    }
}
