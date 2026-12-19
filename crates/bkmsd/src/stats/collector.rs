use super::counters::Counters;
use super::{
    config::Settings,
    delivery::{Delivery, Slot},
    model::*,
};
use anyhow::Error;
use bkmsd_core::{Body, Stats};
use bytes::Bytes;
use http::{Response, StatusCode, header};
use http_body_util::BodyExt;
use hyper::body::{Body as HttpBody, Frame, SizeHint};
use std::{
    collections::{BTreeMap, VecDeque},
    net::SocketAddr,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
    },
    task::{Context, Poll},
    time::Instant,
};

const MAX_ACTIVE: usize = 256;
const MAX_RECORDS: usize = 1024;
const FLUSH_RECORDS: usize = MAX_RECORDS / 2;

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::FutureExt;

    #[tokio::test]
    async fn periodic_flush_can_consume_the_records_before_pressure_is_polled() {
        let collector = Arc::new(Collector::new(
            Settings::default(),
            Default::default(),
            Entry::Serve,
        ));
        for _ in 0..FLUSH_RECORDS {
            collector.task(Entry::Serve, None, None, true).finish(None);
        }
        assert_eq!(collector.take_records().len(), FLUSH_RECORDS);
        let mut flush = std::pin::pin!(collector.flush_under_pressure());
        assert!(flush.as_mut().now_or_never().is_none());
        for _ in 1..FLUSH_RECORDS {
            collector.task(Entry::Serve, None, None, true).finish(None);
        }
        assert!(flush.as_mut().now_or_never().is_none());
        collector.task(Entry::Serve, None, None, true).finish(None);
        assert!(flush.now_or_never().is_some());
    }
}

#[derive(Default)]
pub struct Edges {
    pub client_received_bytes: AtomicU64,
    pub file_written_bytes: AtomicU64,
    pub tunnel_download_bytes: AtomicU64,
    pub tunnel_upload_bytes: AtomicU64,
    pub logical_requests: AtomicU64,
    pub started_tasks: AtomicU64,
    pub completed_tasks: AtomicU64,
    pub failed_tasks: AtomicU64,
    pub cancelled_tasks: AtomicU64,
    pub accelerated_tasks: AtomicU64,
    pub tunnels: AtomicU64,
    pub errors: AtomicU64,
    pub dropped_records: AtomicU64,
    pub active_tasks: AtomicU64,
    pub active_connections: AtomicU64,
    pub active_tunnels: AtomicU64,
}

pub struct Collector {
    pub settings: Settings,
    pub counts: Arc<Counters>,
    entry: Entry,
    started_at: i64,
    pub started_millis: i64,
    start: Instant,
    next: AtomicU64,
    detailed_active: AtomicU64,
    record_pressure: tokio::sync::Notify,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    listen: Option<SocketAddr>,
    active: BTreeMap<u64, Arc<Live>>,
    records: Vec<TaskRecord>,
    settling: Vec<Arc<Live>>,
    samples: VecDeque<(Instant, Speed, Metrics)>,
    peak_download: u64,
    peak_upload: u64,
    storage: StorageState,
}

struct Live {
    start: Instant,
    data: Mutex<(TaskRecord, Stats, u64, Instant, u64)>,
    delivered: AtomicU64,
    upload: AtomicU64,
    suffix: Mutex<Option<Stats>>,
}

impl Collector {
    pub fn new(settings: Settings, counts: Arc<Counters>, entry: Entry) -> Self {
        Self {
            settings,
            counts,
            entry,
            started_at: now(),
            started_millis: now_millis(),
            start: Instant::now(),
            next: 0.into(),
            detailed_active: 0.into(),
            record_pressure: tokio::sync::Notify::new(),
            state: Mutex::default(),
        }
    }

    pub fn entry(&self) -> Entry {
        self.entry
    }

    pub fn listen(&self, address: SocketAddr) {
        self.state.lock().unwrap().listen = Some(address);
    }

    pub fn set_storage(&self, storage: StorageState) {
        self.state.lock().unwrap().storage = storage;
    }

    pub fn sample(&self) -> Metrics {
        let metrics = self.counts.metrics();
        let current = Instant::now();
        let mut state = self.state.lock().unwrap();
        let empty = Speed {
            at: now(),
            download_bytes_per_sec: 0,
            upload_bytes_per_sec: 0,
        };
        let speed = state
            .samples
            .iter()
            .rev()
            .take_while(|(at, _, _)| current.duration_since(*at).as_secs() < 6)
            .last()
            .or_else(|| state.samples.back())
            .map_or(empty.clone(), |(at, _, before)| {
                let elapsed = current.duration_since(*at).as_secs_f64();
                let delta = metrics.since(*before);
                Speed {
                    at: empty.at,
                    download_bytes_per_sec: per_second(
                        delta
                            .upstream_bytes
                            .saturating_add(delta.tunnel_download_bytes),
                        elapsed,
                    ),
                    upload_bytes_per_sec: per_second(
                        delta
                            .upstream_upload_bytes
                            .saturating_add(delta.tunnel_upload_bytes),
                        elapsed,
                    ),
                }
            });
        state.peak_download = state.peak_download.max(speed.download_bytes_per_sec);
        state.peak_upload = state.peak_upload.max(speed.upload_bytes_per_sec);
        while state
            .samples
            .front()
            .is_some_and(|(at, _, _)| current.duration_since(*at).as_secs() >= 900)
            || state.samples.len() >= 900
        {
            state.samples.pop_front();
        }
        state.samples.push_back((current, speed, metrics));
        for item in state.active.values() {
            let mut data = item.data.lock().unwrap();
            let delivered = item.delivered.load(Relaxed);
            data.4 = per_second(
                delivered.saturating_sub(data.2),
                current.duration_since(data.3).as_secs_f64(),
            );
            data.0.peak_bytes_per_sec = data.0.peak_bytes_per_sec.max(data.4);
            data.2 = delivered;
            data.3 = current;
        }
        metrics
    }

    pub fn take_records(&self) -> Vec<TaskRecord> {
        self.settle();
        std::mem::take(&mut self.state.lock().unwrap().records)
    }

    pub async fn flush_under_pressure(&self) {
        loop {
            self.record_pressure.notified().await;
            if self.state.lock().unwrap().records.len() >= FLUSH_RECORDS {
                return;
            }
        }
    }

    pub fn settle(&self) {
        let mut state = self.state.lock().unwrap();
        let mut settling = std::mem::take(&mut state.settling);
        settling.retain(|live| {
            if live.workers_active() {
                true
            } else {
                self.record(&mut state, live);
                false
            }
        });
        state.settling = settling;
    }

    pub fn settling(&self) -> bool {
        let state = self.state.lock().unwrap();
        self.detailed_active.load(Relaxed) > state.active.len() as u64
    }

    pub fn snapshot(&self) -> Snapshot {
        let state = self.state.lock().unwrap();
        let edges = &self.counts.edges;
        Snapshot {
            schema_version: VERSION,
            pid: std::process::id(),
            entry: self.entry,
            listen: state.listen,
            started_at: self.started_at,
            uptime_secs: self.start.elapsed().as_secs(),
            mode: self.settings.mode,
            metrics: self.counts.metrics(),
            active_tasks: edges.active_tasks.load(Relaxed),
            active_connections: edges.active_connections.load(Relaxed),
            active_tunnels: edges.active_tunnels.load(Relaxed),
            speed: state
                .samples
                .back()
                .map(|(_, speed, _)| speed.clone())
                .unwrap_or_else(|| Speed {
                    at: now(),
                    download_bytes_per_sec: 0,
                    upload_bytes_per_sec: 0,
                }),
            peak_download_bytes_per_sec: state.peak_download,
            peak_upload_bytes_per_sec: state.peak_upload,
            trend: state
                .samples
                .iter()
                .map(|(_, speed, _)| speed.clone())
                .collect(),
            active: state
                .active
                .iter()
                .map(|(&id, item)| {
                    let data = item.data.lock().unwrap();
                    ActiveTask {
                        id,
                        task: read_record(item, &data.0, &data.1, false),
                        bytes_per_sec: data.4,
                    }
                })
                .collect(),
            storage: state.storage,
        }
    }

    pub fn task(
        self: &Arc<Self>,
        entry: Entry,
        host: Option<&str>,
        filename: Option<&str>,
        download: bool,
    ) -> Task {
        let edges = &self.counts.edges;
        if entry != Entry::Download {
            edges.logical_requests.fetch_add(1, Relaxed);
        }
        if download {
            if entry == Entry::Download {
                edges.started_tasks.fetch_add(1, Relaxed);
            }
            edges.active_tasks.fetch_add(1, Relaxed);
        }
        let mut state = self.state.lock().unwrap();
        if self.detailed_active.load(Relaxed) >= MAX_ACTIVE as u64 {
            edges.dropped_records.fetch_add(1, Relaxed);
            return Task(
                None,
                Some(Overflow {
                    counts: self.counts.clone(),
                    download,
                    entry,
                    tunnel: AtomicBool::new(false),
                    segmented: AtomicBool::new(false),
                    observed: Mutex::default(),
                }),
            );
        }
        self.detailed_active.fetch_add(1, Relaxed);
        let (domain, filename) = self.settings.identity(host, filename);
        let started_at_millis = now_millis();
        let record = TaskRecord {
            started_at: started_at_millis.div_euclid(1000),
            started_at_millis,
            domain,
            filename,
            entry,
            download,
            detailed: self.settings.mode == Mode::Detailed,
            ..Default::default()
        };
        let start = Instant::now();
        let live = Arc::new(Live {
            start,
            data: Mutex::new((record, Stats::default(), 0, start, 0)),
            delivered: 0.into(),
            upload: 0.into(),
            suffix: Mutex::default(),
        });
        let id = self.next.fetch_add(1, Relaxed);
        state.active.insert(id, live.clone());
        Task(
            Some(Arc::new(Tracked {
                collector: self.clone(),
                id,
                live,
            })),
            None,
        )
    }
}

fn read_record(live: &Live, template: &TaskRecord, source: &Stats, finished: bool) -> TaskRecord {
    let mut record = template.clone();
    record.delivered_bytes = live.delivered.load(Relaxed);
    record.upload_bytes = live
        .upload
        .load(Relaxed)
        .saturating_add(source.upload_bytes());
    if record.outcome == Outcome::Active {
        record.elapsed_millis = live.start.elapsed().as_millis() as u64;
    }
    record.average_bytes_per_sec = per_second(
        record.delivered_bytes,
        record.elapsed_millis as f64 / 1000.0,
    );
    record.peak_bytes_per_sec = record.peak_bytes_per_sec.max(record.average_bytes_per_sec);
    record.upstream_bytes += source.upstream_bytes.load(Relaxed);
    record.retries += source.retries.load(Relaxed);
    record.rate_limits += source.rate_limits.load(Relaxed);
    record.observation = if record.method == Method::Tunnel {
        bkmsd_core::Observation {
            reason: Some(bkmsd_core::DecisionReason::HttpsTunnel),
            ..Default::default()
        }
    } else {
        source.observation()
    };
    if !finished && let Some(suffix) = live.suffix.lock().unwrap().as_ref() {
        let observation = suffix.observation();
        record.upstream_bytes += suffix.upstream_bytes.load(Relaxed);
        record.retries += suffix.retries.load(Relaxed);
        record.rate_limits += suffix.rate_limits.load(Relaxed);
        record.observation.segments += observation.segments;
        record.observation.current_concurrency += observation.current_concurrency;
        record.observation.peak_concurrency = record
            .observation
            .peak_concurrency
            .max(observation.peak_concurrency);
    }
    if record.method == Method::Pending && record.observation.segments > 0 {
        record.method = Method::Segmented;
    }
    record
}

#[derive(Default)]
pub struct Task(Option<Arc<Tracked>>, Option<Overflow>);

struct Overflow {
    counts: Arc<Counters>,
    download: bool,
    entry: Entry,
    tunnel: AtomicBool,
    segmented: AtomicBool,
    observed: Mutex<Option<Stats>>,
}

pub(crate) struct Tracked {
    collector: Arc<Collector>,
    id: u64,
    live: Arc<Live>,
}

impl Task {
    pub fn tracked(&self) -> bool {
        self.0.is_some()
    }

    pub fn has_segments(&self) -> bool {
        self.0
            .as_ref()
            .is_some_and(|task| task.live.data.lock().unwrap().1.observation().segments > 0)
    }

    pub(crate) fn flight_lifetime(&self) -> Option<Arc<Tracked>> {
        self.0.clone()
    }

    pub(crate) fn suffix_stats(&self) -> Option<Stats> {
        self.0.as_ref().map(|task| {
            let stats = Stats::default();
            *task.live.suffix.lock().unwrap() = Some(stats.clone());
            stats
        })
    }

    pub fn stats(&self) -> Stats {
        self.0
            .as_ref()
            .map(|task| task.live.data.lock().unwrap().1.clone())
            .unwrap_or_default()
    }

    pub fn set_stats(&self, source: Stats, redirect: bool) {
        if let Some(task) = &self.0 {
            let mut data = task.live.data.lock().unwrap();
            if redirect {
                data.0.upstream_bytes += data.1.upstream_bytes.load(Relaxed);
                data.0.retries += data.1.retries.load(Relaxed);
                data.0.rate_limits += data.1.rate_limits.load(Relaxed);
                data.0.method = Method::Pending;
            }
            data.1 = source;
        }
    }

    pub fn set_method(&self, method: Method) {
        if let Some(task) = &self.0 {
            let mut data = task.live.data.lock().unwrap();
            if method == Method::Tunnel && data.0.method != Method::Tunnel {
                task.collector
                    .counts
                    .edges
                    .active_tunnels
                    .fetch_add(1, Relaxed);
                task.collector.counts.edges.tunnels.fetch_add(1, Relaxed);
            }
            data.0.method = method;
        } else if let Some(overflow) = &self.1 {
            if method == Method::Tunnel && !overflow.tunnel.swap(true, Relaxed) {
                overflow.counts.edges.active_tunnels.fetch_add(1, Relaxed);
                overflow.counts.edges.tunnels.fetch_add(1, Relaxed);
            }
            overflow
                .segmented
                .store(method == Method::Segmented, Relaxed);
        }
    }

    pub fn size(&self, size: Option<u64>, resumed: u64) {
        if let Some(task) = &self.0 {
            let mut data = task.live.data.lock().unwrap();
            data.0.size_bytes = size;
            data.0.object_bytes = size;
            data.0.resumed_bytes = resumed;
        }
    }

    pub fn delivered(&self, bytes: u64, file: bool) {
        if let Some(task) = &self.0 {
            task.live.delivered.fetch_add(bytes, Relaxed);
        }
        if let Some(edges) = self.edges() {
            let count = if file {
                &edges.file_written_bytes
            } else {
                &edges.client_received_bytes
            };
            count.fetch_add(bytes, Relaxed);
        }
    }

    fn edges(&self) -> Option<&Edges> {
        self.0
            .as_ref()
            .map(|task| &task.collector.counts.edges)
            .or_else(|| self.1.as_ref().map(|overflow| &overflow.counts.edges))
    }

    pub fn tunnel_bytes(&self, bytes: u64, upstream: bool) {
        if let Some(task) = &self.0 {
            let local = if upstream {
                &task.live.upload
            } else {
                &task.live.delivered
            };
            local.fetch_add(bytes, Relaxed);
        }
        if let Some(edges) = self.edges() {
            let global = if upstream {
                &edges.tunnel_upload_bytes
            } else {
                &edges.tunnel_download_bytes
            };
            global.fetch_add(bytes, Relaxed);
        }
    }

    pub fn collecting(&self) -> bool {
        self.edges().is_some()
    }

    pub fn finish(&mut self, error: Option<ErrorKind>) {
        let outcome = if error.is_some() {
            Outcome::Failed
        } else {
            Outcome::Completed
        };
        self.end(error, outcome);
    }

    fn end(&mut self, error: Option<ErrorKind>, outcome: Outcome) {
        if let Some(task) = self.0.take() {
            task.finish(error, outcome);
        } else if let Some(overflow) = self.1.take() {
            finish_edges(
                &overflow.counts.edges,
                overflow.download,
                overflow.entry,
                overflow.tunnel.load(Relaxed),
                overflow.segmented.load(Relaxed)
                    && overflow
                        .observed
                        .lock()
                        .unwrap()
                        .as_ref()
                        .is_some_and(|stats| stats.observation().segments > 0),
                outcome,
                error,
            );
        }
    }

    fn slot(&self, delivery: &Delivery) -> Option<Arc<Slot>> {
        let live = self.0.as_ref().map(|task| task.live.clone());
        let counts = self
            .0
            .as_ref()
            .map(|task| task.collector.counts.clone())
            .or_else(|| self.1.as_ref().map(|overflow| overflow.counts.clone()))?;
        delivery.observe(Box::new(move |bytes| {
            if let Some(live) = &live {
                live.delivered.fetch_add(bytes, Relaxed);
            }
            counts.edges.client_received_bytes.fetch_add(bytes, Relaxed);
        }))
    }

    fn classify_as_request(&mut self) {
        let changed = if let Some(task) = &self.0 {
            let mut data = task.live.data.lock().unwrap();
            std::mem::take(&mut data.0.download)
        } else if let Some(overflow) = &mut self.1 {
            std::mem::take(&mut overflow.download)
        } else {
            false
        };
        if changed && let Some(edges) = self.edges() {
            edges.active_tasks.fetch_sub(1, Relaxed);
        }
    }

    pub fn response(
        mut self,
        mut response: Response<Body>,
        body_allowed: bool,
        delivery: &Delivery,
    ) -> Response<Body> {
        if !self.collecting() {
            return response;
        }
        if let Some(source) = response.extensions().get::<Stats>() {
            self.set_stats(source.clone(), false);
            if let Some(overflow) = &self.1 {
                *overflow.observed.lock().unwrap() = Some(source.clone());
            }
            self.set_method(if source.decision == "parallel" {
                Method::Segmented
            } else {
                Method::Stream
            });
        } else {
            self.set_method(
                response
                    .extensions()
                    .get::<Method>()
                    .copied()
                    .unwrap_or(Method::Stream),
            );
        }
        let status = response.status();
        if status.is_redirection()
            || matches!(status, StatusCode::NO_CONTENT | StatusCode::RESET_CONTENT)
        {
            self.classify_as_request();
        }
        let length = response
            .headers()
            .get(header::CONTENT_LENGTH)
            .and_then(|value| value.to_str().ok()?.parse().ok());
        self.size(length, 0);
        if let Some(task) = &self.0
            && let Some(total) = response
                .headers()
                .get(header::CONTENT_RANGE)
                .and_then(|value| value.to_str().ok()?.rsplit_once('/')?.1.parse().ok())
        {
            task.live.data.lock().unwrap().0.object_bytes = Some(total);
        }
        let error = ErrorKind::response(status);
        let slot = self.slot(delivery);
        if !body_allowed
            || status == StatusCode::NO_CONTENT
            || status == StatusCode::NOT_MODIFIED
            || response.body().is_end_stream()
            || length == Some(0)
        {
            finish_delivery(&mut self, slot.as_ref(), error);
        } else {
            response = response.map(|inner| {
                ObservedBody {
                    inner,
                    task: self,
                    remaining: length,
                    error,
                    slot,
                    sealed: false,
                }
                .boxed_unsync()
            });
        }
        response
    }
}

impl Drop for Task {
    fn drop(&mut self) {
        self.end(None, Outcome::Cancelled);
    }
}

impl Tracked {
    fn finish(&self, error: Option<ErrorKind>, outcome: Outcome) {
        let mut state = self.collector.state.lock().unwrap();
        let mut data = self.live.data.lock().unwrap();
        data.0.outcome = outcome;
        data.0.error = error;
        data.0.ended_at = now();
        data.0.elapsed_millis = self.live.start.elapsed().as_millis() as u64;
        let mut method = data.0.method;
        let segments = data.1.observation().segments;
        if method == Method::Pending && segments > 0 {
            method = Method::Segmented;
        }
        if method == Method::Segmented
            && segments == 0
            && outcome == Outcome::Completed
            && self.live.delivered.load(Relaxed) > 0
        {
            method = Method::Cache;
        }
        data.0.method = method;
        finish_edges(
            &self.collector.counts.edges,
            data.0.download,
            data.0.entry,
            method == Method::Tunnel,
            method == Method::Segmented,
            outcome,
            error,
        );
        state.active.remove(&self.id);
    }
}

impl Live {
    fn workers_active(&self) -> bool {
        self.data.lock().unwrap().1.workers_active()
            || self
                .suffix
                .lock()
                .unwrap()
                .as_ref()
                .is_some_and(Stats::workers_active)
    }
}

impl Drop for Tracked {
    fn drop(&mut self) {
        let mut state = self.collector.state.lock().unwrap();
        if self.live.workers_active() {
            state.settling.push(self.live.clone());
        } else {
            self.collector.record(&mut state, &self.live);
        }
    }
}

impl Collector {
    fn record(&self, state: &mut State, live: &Live) {
        let mut record = {
            let data = live.data.lock().unwrap();
            let mut record = read_record(live, &data.0, &data.1, true);
            if record.method != Method::Tunnel {
                record.observation = data.1.finished_observation();
            }
            if let Some(suffix) = live.suffix.lock().unwrap().as_ref() {
                let observation = suffix.finished_observation();
                record.upstream_bytes += suffix.upstream_bytes.load(Relaxed);
                record.retries += suffix.retries.load(Relaxed);
                record.rate_limits += suffix.rate_limits.load(Relaxed);
                record.observation.segments += observation.segments;
                record.observation.probe_payload_bytes += observation.probe_payload_bytes;
                record.observation.segment_bytes += observation.segment_bytes;
                record.observation.retry_bytes += observation.retry_bytes;
                record.observation.discarded_segment_bytes += observation.discarded_segment_bytes;
                record.observation.peak_concurrency = record
                    .observation
                    .peak_concurrency
                    .max(observation.peak_concurrency);
                record.observation.reason = observation.reason.or(record.observation.reason);
            }
            record.extra_bytes = record
                .observation
                .probe_payload_bytes
                .saturating_add(record.observation.discarded_segment_bytes);
            record
        };
        self.detailed_active.fetch_sub(1, Relaxed);
        if record.outcome == Outcome::Active {
            record.outcome = Outcome::Cancelled;
        }
        if record.download
            || record.error.is_some()
            || record.detailed
            || record.observation.reason.is_some()
        {
            if state.records.len() < MAX_RECORDS {
                state.records.push(record);
                if state.records.len() == FLUSH_RECORDS {
                    self.record_pressure.notify_one();
                }
            } else {
                self.counts.edges.dropped_records.fetch_add(1, Relaxed);
            }
        }
    }
}

fn finish_edges(
    edges: &Edges,
    download: bool,
    entry: Entry,
    tunnel: bool,
    segmented: bool,
    outcome: Outcome,
    error: Option<ErrorKind>,
) {
    if download {
        if entry != Entry::Download {
            edges.started_tasks.fetch_add(1, Relaxed);
        }
        edges.active_tasks.fetch_sub(1, Relaxed);
        let counter = match outcome {
            Outcome::Completed => &edges.completed_tasks,
            Outcome::Failed => &edges.failed_tasks,
            Outcome::Cancelled | Outcome::Active => &edges.cancelled_tasks,
        };
        counter.fetch_add(1, Relaxed);
        if segmented {
            edges.accelerated_tasks.fetch_add(1, Relaxed);
        }
    }
    if tunnel {
        edges.active_tunnels.fetch_sub(1, Relaxed);
    }
    if error.is_some() {
        edges.errors.fetch_add(1, Relaxed);
    }
}

struct ObservedBody {
    inner: Body,
    task: Task,
    remaining: Option<u64>,
    error: Option<ErrorKind>,
    slot: Option<Arc<Slot>>,
    sealed: bool,
}

fn finish_delivery(task: &mut Task, slot: Option<&Arc<Slot>>, error: Option<ErrorKind>) {
    if let Some(slot) = slot {
        slot.finish(std::mem::take(task), error);
    } else {
        task.finish(error);
    }
}

impl ObservedBody {
    fn seal(&mut self) {
        if !self.sealed {
            self.sealed = true;
            finish_delivery(&mut self.task, self.slot.as_ref(), self.error);
        }
    }
}

impl HttpBody for ObservedBody {
    type Data = Bytes;
    type Error = Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Error>>> {
        let frame = std::task::ready!(Pin::new(&mut self.inner).poll_frame(cx));
        match &frame {
            Some(Ok(frame)) => {
                if let Some(data) = frame.data_ref() {
                    let bytes = data.len() as u64;
                    if let Some(slot) = &self.slot {
                        slot.buffer(bytes);
                    }
                    if let Some(remaining) = &mut self.remaining {
                        *remaining = remaining.saturating_sub(bytes);
                    }
                }
                if frame.is_trailers() {
                    self.seal();
                }
            }
            Some(Err(error)) => {
                let fallback = if self.task.has_segments() {
                    ErrorKind::Segment
                } else {
                    ErrorKind::Io
                };
                self.task.finish(Some(ErrorKind::classify(error, fallback)));
                self.sealed = true;
                if let Some(slot) = &self.slot {
                    slot.abort();
                }
            }
            None => {
                self.seal();
            }
        }
        Poll::Ready(frame)
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

impl Drop for ObservedBody {
    fn drop(&mut self) {
        if self.remaining == Some(0) || self.inner.is_end_stream() {
            self.seal();
        } else if !self.sealed
            && let Some(slot) = &self.slot
        {
            slot.abort();
        }
    }
}
