use serde::{Deserialize, Serialize};
use std::sync::{
    Mutex, OnceLock,
    atomic::{AtomicU64, Ordering::Relaxed},
};
use tokio::time::Instant;

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum DecisionReason {
    Disabled,
    Method,
    RequestBody,
    HttpsTunnel,
    RequestConditions,
    RequestRange,
    Encoding,
    BelowThreshold,
    EmptyObject,
    RangeUnsupported,
    MissingValidator,
    WeakValidator,
    ProbeFailed,
    OriginLimited,
    IncompatibleResponse,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct Observation {
    pub reason: Option<DecisionReason>,
    /// Time through probe headers and, for a valid 206, its complete body.
    pub probe_millis: Option<u64>,
    /// Time from starting the transfer until its first usable body data.
    pub first_byte_millis: Option<u64>,
    /// Upstream segment requests excluding retries and cache hits.
    pub segments: u64,
    /// Maximum overlapping segment send attempts, including their body reads.
    pub peak_concurrency: u64,
    #[serde(default)]
    pub current_concurrency: u64,
    #[serde(default)]
    pub probe_payload_bytes: u64,
    pub segment_bytes: u64,
    pub retry_bytes: u64,
    pub discarded_segment_bytes: u64,
    pub baseline_bytes_per_sec: Option<u64>,
}

#[derive(Debug)]
pub(super) struct Tracker {
    start: Instant,
    reason: Mutex<Option<DecisionReason>>,
    probe_millis: OnceLock<u64>,
    first_byte_millis: OnceLock<u64>,
    pub segments: AtomicU64,
    active: AtomicU64,
    peak_concurrency: AtomicU64,
    pub segment_bytes: AtomicU64,
    pub probe_payload_bytes: AtomicU64,
    pub accepted_segment_bytes: AtomicU64,
    pub retry_bytes: AtomicU64,
    pub discarded_segment_bytes: AtomicU64,
}

impl Default for Tracker {
    fn default() -> Self {
        Self {
            start: Instant::now(),
            reason: Default::default(),
            probe_millis: Default::default(),
            first_byte_millis: Default::default(),
            segments: Default::default(),
            active: Default::default(),
            peak_concurrency: Default::default(),
            segment_bytes: Default::default(),
            probe_payload_bytes: Default::default(),
            accepted_segment_bytes: Default::default(),
            retry_bytes: Default::default(),
            discarded_segment_bytes: Default::default(),
        }
    }
}

impl Tracker {
    pub fn snapshot(&self, finished: bool) -> Observation {
        let accepted = self.accepted_segment_bytes.load(Relaxed);
        let retry = self.retry_bytes.load(Relaxed);
        let discarded = self.discarded_segment_bytes.load(Relaxed);
        let segment_bytes = self.segment_bytes.load(Relaxed);
        let current_concurrency = self.active.load(Relaxed);
        Observation {
            reason: *self.reason.lock().unwrap(),
            probe_millis: self.probe_millis.get().copied(),
            first_byte_millis: self.first_byte_millis.get().copied(),
            segments: self.segments.load(Relaxed),
            peak_concurrency: self.peak_concurrency.load(Relaxed).max(current_concurrency),
            current_concurrency,
            probe_payload_bytes: self.probe_payload_bytes.load(Relaxed),
            segment_bytes,
            retry_bytes: retry.min(segment_bytes),
            discarded_segment_bytes: if finished {
                segment_bytes.saturating_sub(accepted)
            } else {
                discarded.min(segment_bytes)
            },
            baseline_bytes_per_sec: None,
        }
    }

    pub fn set_reason(&self, reason: DecisionReason) {
        let mut current = self.reason.lock().unwrap();
        if *current != Some(DecisionReason::IncompatibleResponse) {
            *current = Some(reason);
        }
    }

    pub fn probe(&self) -> Probe<'_> {
        Probe(self, Instant::now())
    }

    pub fn first_byte(&self) {
        self.first_byte_millis
            .get_or_init(|| millis_since(self.start));
    }

    pub fn segment_attempt(&self) -> SegmentAttempt<'_> {
        let active = self.active.fetch_add(1, Relaxed) + 1;
        self.peak_concurrency.fetch_max(active, Relaxed);
        SegmentAttempt(self)
    }
}

fn millis_since(start: Instant) -> u64 {
    start.elapsed().as_millis().try_into().unwrap_or(u64::MAX)
}

pub(super) struct Probe<'a>(&'a Tracker, Instant);
impl Drop for Probe<'_> {
    fn drop(&mut self) {
        let _ = self.0.probe_millis.set(millis_since(self.1));
    }
}

pub(super) struct SegmentAttempt<'a>(&'a Tracker);
impl Drop for SegmentAttempt<'_> {
    fn drop(&mut self) {
        self.0.active.fetch_sub(1, Relaxed);
    }
}
