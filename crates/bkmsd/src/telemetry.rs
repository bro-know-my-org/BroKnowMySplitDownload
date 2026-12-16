//! Process-local counters only. No URLs, paths, headers or client identities.
use bkmsd_core::{Engine, Traffic};
use serde::Serialize;
use std::{
    sync::{Arc, atomic::AtomicU64},
    time::Duration,
};

#[derive(Default, Serialize)]
pub struct Counters {
    #[serde(flatten)]
    traffic: Traffic,
    pub cache_hit_bytes: AtomicU64,
    pub cache_write_bytes: AtomicU64,
    pub shared_bytes: AtomicU64,
}

#[derive(Clone, Default)]
pub struct Reporter(pub Option<Arc<Counters>>);

impl Reporter {
    pub fn attach(&self, engine: Engine) -> Engine {
        match &self.0 {
            Some(counters) => engine.with_traffic(counters.traffic.clone()),
            None => engine,
        }
    }

    pub async fn periodic(&self, seconds: u32) {
        if seconds == 0 {
            return std::future::pending().await;
        }
        loop {
            tokio::time::sleep(Duration::from_secs(seconds.into())).await;
            self.emit("running");
        }
    }

    pub fn emit(&self, phase: &str) {
        if let Some(counters) = &self.0 {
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
            eprintln!("{record}");
        }
    }
}

#[cfg(feature = "heap-profile")]
#[global_allocator]
static ALLOCATOR: &stats_alloc::StatsAlloc<std::alloc::System> = &stats_alloc::INSTRUMENTED_SYSTEM;
