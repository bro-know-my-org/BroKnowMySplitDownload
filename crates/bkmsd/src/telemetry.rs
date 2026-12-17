//! Process-local counters only. No URLs, paths, headers or client identities.
use bkmsd_core::{Engine, Traffic};
use serde::Serialize;
use std::{
    sync::{Arc, atomic::AtomicU64},
    time::Duration,
};

#[derive(Default, Serialize)]
pub struct Counters {
    #[serde(skip)]
    ready: tokio::sync::Notify,

    #[serde(flatten)]
    traffic: Traffic,
    pub cache_hit_bytes: AtomicU64,
    pub cache_write_bytes: AtomicU64,
    pub shared_bytes: AtomicU64,
}

#[derive(Clone, Default)]
pub struct Reporter(pub Option<Arc<Counters>>, Option<Writer>);

type Writer = std::sync::mpsc::Sender<(String, tokio::sync::oneshot::Sender<()>)>;

fn writer() -> std::io::Result<Writer> {
    use std::io::Write;
    let (tx, rx) = std::sync::mpsc::channel::<(String, tokio::sync::oneshot::Sender<()>)>();
    std::thread::Builder::new().spawn(move || {
        for (line, done) in rx {
            let _ = writeln!(std::io::stderr(), "{line}");
            let _ = done.send(());
        }
    })?;
    Ok(tx)
}

impl Reporter {
    pub fn new(enabled: bool) -> std::io::Result<Self> {
        Ok(Self(
            enabled.then(Default::default),
            enabled.then(writer).transpose()?,
        ))
    }

    pub fn attach(&self, engine: Engine) -> Engine {
        match &self.0 {
            Some(counters) => engine.with_traffic(counters.traffic.clone()),
            None => engine,
        }
    }

    pub fn listening(&self) {
        if let Some(stats) = &self.0 {
            stats.ready.notify_one();
        }
    }

    pub async fn periodic(&self, seconds: u32) {
        if seconds == 0 {
            return std::future::pending().await;
        }
        self.0.as_ref().unwrap().ready.notified().await;
        loop {
            tokio::time::sleep(Duration::from_secs(seconds.into())).await;
            self.emit("running").await;
        }
    }

    pub async fn emit(&self, phase: &str) {
        let line = if let Some(counters) = &self.0 {
            #[cfg(feature = "heap-profile")]
            let heap = ALLOCATOR.stats();
            let mut record = serde_json::json!(counters);
            #[cfg(feature = "heap-profile")]
            {
                record["live_heap_bytes"] = heap
                    .bytes_allocated
                    .saturating_sub(heap.bytes_deallocated)
                    .into();
                record["live_allocations"] =
                    heap.allocations.saturating_sub(heap.deallocations).into();
            }
            record["event"] = "proxy_stats".into();
            record["phase"] = phase.into();
            record.to_string()
        } else if phase == "timeout" {
            "Shutdown deadline reached, closing remaining connections".into()
        } else {
            return;
        };
        // Only one sample can be pending when the final record is queued.
        if let Some(tx) = self.1.clone().or_else(|| writer().ok()) {
            let (done, written) = tokio::sync::oneshot::channel();
            let _ = tx.send((line, done));
            let _ = written.await;
        }
    }
}

#[cfg(feature = "heap-profile")]
#[global_allocator]
static ALLOCATOR: &stats_alloc::StatsAlloc<std::alloc::System> = &stats_alloc::INSTRUMENTED_SYSTEM;
