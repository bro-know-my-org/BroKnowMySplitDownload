use super::{collector::Edges, model::Metrics};
use bkmsd_core::{Traffic, TrafficDetails};
use serde::Serialize;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

#[derive(Default, Serialize)]
pub struct Counters {
    #[serde(skip)]
    pub ready: tokio::sync::Notify,

    #[serde(flatten)]
    pub traffic: Traffic,
    #[serde(flatten)]
    pub details: TrafficDetails,
    pub cache_hit_bytes: AtomicU64,
    pub cache_write_bytes: AtomicU64,
    pub shared_bytes: AtomicU64,
    #[serde(skip)]
    pub edges: Edges,
}

impl Counters {
    pub fn metrics(&self) -> Metrics {
        let t = &self.traffic;
        let e = &self.edges;
        let detail = &self.details;
        let upload = detail.upstream_upload_bytes.load(Relaxed);
        Metrics {
            upstream_bytes: t.upstream_bytes.load(Relaxed),
            upstream_upload_bytes: upload,
            client_received_bytes: e.client_received_bytes.load(Relaxed),
            client_sent_bytes: upload,
            file_written_bytes: e.file_written_bytes.load(Relaxed),
            stream_bytes: detail.stream_bytes.load(Relaxed),
            segment_bytes: detail.segment_bytes.load(Relaxed),
            probe_bytes: detail.probe_payload_bytes.load(Relaxed),
            retry_bytes: detail.retry_bytes.load(Relaxed),
            discarded_segment_bytes: detail.discarded_segment_bytes.load(Relaxed),
            tunnel_download_bytes: e.tunnel_download_bytes.load(Relaxed),
            tunnel_upload_bytes: e.tunnel_upload_bytes.load(Relaxed),
            cache_hit_bytes: self.cache_hit_bytes.load(Relaxed),
            cache_write_bytes: self.cache_write_bytes.load(Relaxed),
            shared_bytes: self.shared_bytes.load(Relaxed),
            requests: t.requests.load(Relaxed),
            logical_requests: e.logical_requests.load(Relaxed),
            segment_requests: detail.segment_requests.load(Relaxed),
            probe_requests: detail.probe_requests.load(Relaxed),
            retry_requests: detail.retry_requests.load(Relaxed),
            rate_limits: t.rate_limits.load(Relaxed),
            started_tasks: e.started_tasks.load(Relaxed),
            completed_tasks: e.completed_tasks.load(Relaxed),
            failed_tasks: e.failed_tasks.load(Relaxed),
            cancelled_tasks: e.cancelled_tasks.load(Relaxed),
            accelerated_tasks: e.accelerated_tasks.load(Relaxed),
            tunnels: e.tunnels.load(Relaxed),
            errors: e.errors.load(Relaxed),
            dropped_records: e.dropped_records.load(Relaxed),
        }
    }
}
