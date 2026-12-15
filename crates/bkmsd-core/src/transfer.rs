use super::*;
use anyhow::bail;
use futures_util::StreamExt;
use hyper::body::Frame;
use std::{collections::VecDeque, ops::Range};
use tokio::{sync::OwnedSemaphorePermit, time::sleep};
use tokio_util::task::AbortOnDropHandle;

// A short body can be resumed. Once the payload is full, only framing may
// remain. Failure in that phase must never cause a replay.
pub(super) async fn read(
    mut body: Incoming,
    buf: &mut Vec<u8>,
    target: usize,
    stats: &Stats,
) -> Result<bool> {
    loop {
        let finalizing = buf.len() == target;
        let deadline = Duration::from_secs(if finalizing { 5 } else { 30 });
        match timeout(deadline, body.frame()).await {
            Ok(None) => return Ok(finalizing),
            Ok(Some(Ok(frame))) => {
                if let Ok(data) = frame.into_data() {
                    stats.upstream_bytes.fetch_add(data.len() as u64, Relaxed);
                    ensure!(data.len() <= target - buf.len(), "oversized segment");
                    buf.extend_from_slice(&data);
                }
            }
            _ if finalizing => bail!("incomplete HTTP framing after full payload"),
            _ => return Ok(false),
        }
    }
}

struct Plan {
    engine: Engine,
    uri: Uri,
    headers: HeaderMap,
    snapshot: (u64, HeaderValue),
    host: Arc<Semaphore>,
    stats: Stats,
}

// The engine owns the credit through reordering and first-frame staging.
// Consumers can retain delivered frames (e.g. BodyExt::collect), so they
// must not have to release previous frames to obtain the next one.
struct Segment {
    bytes: Bytes,
    _credit: OwnedSemaphorePermit,
}

impl Plan {
    async fn fetch(
        self: Arc<Self>,
        span: Range<u64>,
        permit: OwnedSemaphorePermit,
    ) -> Result<Segment> {
        let len = (span.end - span.start) as usize;
        let mut data = Vec::with_capacity(len);
        for attempt in 0..3 {
            if attempt > 0 {
                self.stats
                    .retries
                    .try_update(Relaxed, Relaxed, |n| (n < 16).then_some(n + 1))
                    .map_err(|_| anyhow::anyhow!("task retry budget exhausted"))?;
                sleep(Duration::from_millis(250 << (attempt - 1))).await;
            }
            let start = span.start + data.len() as u64;
            let mut headers = self.headers.clone();
            headers.insert(RANGE, format!("bytes={start}-{}", span.end - 1).parse()?);
            let _host = self.host.acquire().await?;
            let _global = self.engine.global.acquire().await?;
            let response = match self.engine.request(&self.uri, headers, &self.stats).await {
                Ok(response) => response,
                Err(err)
                    if attempt < 2
                        && (err.is::<tokio::time::error::Elapsed>()
                            || err.chain().any(|cause| {
                                cause.downcast_ref::<std::io::Error>().is_some_and(|e| {
                                    matches!(
                                        e.kind(),
                                        std::io::ErrorKind::ConnectionReset
                                            | std::io::ErrorKind::TimedOut
                                            | std::io::ErrorKind::UnexpectedEof
                                    )
                                })
                            })) =>
                {
                    continue;
                }
                Err(err) => return Err(err),
            };
            ensure!(
                response.status() == 206,
                "expected partial content, got {}",
                response.status()
            );
            ensure!(
                range::validate(response.headers(), start..span.end).as_ref()
                    == Some(&self.snapshot),
                "invalid segment metadata or changed representation"
            );
            if read(response.into_body(), &mut data, len, &self.stats).await? {
                return Ok(Segment {
                    bytes: data.into(),
                    _credit: permit,
                });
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
            let mut width = if cfg.progressive { limit.min(2) } else { limit };
            let start = span.start;
            let mut delivered = 0u64;
            let mut queue = VecDeque::new();
            while !span.is_empty() || !queue.is_empty() {
                while !span.is_empty() && queue.len() < width {
                    let size = if cfg.progressive && span.start == start {
                        cfg.segment_size.min(256 * 1024)
                    } else {
                        cfg.segment_size
                    };
                    let end = span.end.min(span.start.saturating_add(size as u64));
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
                    let task = self.clone().fetch(span.start..end, permit);
                    queue.push_back(AbortOnDropHandle::new(tokio::spawn(task)));
                    span.start = end;
                }
                if let Some(head) = queue.pop_front() {
                    let segment = head.await??;
                    delivered += segment.bytes.len() as u64;
                    yield segment;
                    // This resumes only on the next poll, never on worker completion.
                    // A tiny first frame alone should not open the whole window.
                    if width < limit && delivered >= cfg.segment_size as u64 {
                        width = limit.min(if width == 2 { 3 } else { width * 2 });
                    }
                }
            }
        }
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
        let partial = headers.contains_key(RANGE);
        headers.insert(ACCEPT_ENCODING, HeaderValue::from_static("identity"));
        headers.insert(IF_MATCH, snapshot.1.clone());
        let total = snapshot.0;
        let plan = Arc::new(Plan {
            engine: self.clone(),
            host: self.host_limit(&uri),
            uri,
            headers,
            snapshot,
            stats: stats.clone(),
        });
        let mut stream = Box::pin(plan.ordered(span.clone()));
        let first = stream
            .next()
            .await
            .ok_or_else(|| anyhow::anyhow!("empty transfer"))??;
        let output = futures_util::stream::once(async move { Ok(first) })
            .chain(stream)
            .map(|data| data.map(|segment| Frame::data(segment.bytes)));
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
        response.extensions_mut().insert(stats);
        Ok(response)
    }
}
