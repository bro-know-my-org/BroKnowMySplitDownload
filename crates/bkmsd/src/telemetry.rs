//! Shared counters and the compatibility stderr reporter.
pub use crate::stats::counters::Counters;
use crate::stats::{
    collector::{Collector, Task},
    config::Settings,
    model::{Entry, Mode},
};
use bkmsd_core::Engine;
use std::{
    net::SocketAddr,
    sync::{Arc, atomic::Ordering::Relaxed},
    time::Duration,
};

#[derive(Clone, Default)]
pub struct Reporter(
    pub Option<Arc<Counters>>,
    Option<Writer>,
    pub Option<Arc<Collector>>,
);

type Writer = std::sync::mpsc::SyncSender<(String, tokio::sync::oneshot::Sender<()>)>;

fn writer() -> std::io::Result<Writer> {
    use std::io::Write;
    let (tx, rx) = std::sync::mpsc::sync_channel::<(String, tokio::sync::oneshot::Sender<()>)>(2);
    std::thread::Builder::new().spawn(move || {
        for (line, done) in rx {
            let _ = writeln!(std::io::stderr(), "{line}");
            let _ = done.send(());
        }
    })?;
    Ok(tx)
}

impl Reporter {
    pub fn new(legacy: bool, settings: Settings, entry: Option<Entry>) -> Self {
        let collect = settings.mode != Mode::Off;
        let collector = entry
            .filter(|entry| collect || *entry != Entry::Download)
            .map(|entry| Arc::new(Collector::new(settings, Arc::default(), entry)));
        let writer = if legacy && collect && collector.is_some() {
            match writer() {
                Ok(writer) => Some(writer),
                Err(_) => {
                    eprintln!("Statistics stderr writer could not start");
                    None
                }
            }
        } else {
            None
        };
        Self(
            collector
                .as_ref()
                .filter(|_| collect)
                .map(|stats| stats.counts.clone()),
            writer,
            collector,
        )
    }

    pub fn attach(&self, engine: Engine) -> Engine {
        match &self.0 {
            Some(counters) => {
                engine.with_traffic_details(counters.traffic.clone(), counters.details.clone())
            }
            None => engine,
        }
    }

    pub fn listen(&self, address: SocketAddr) {
        if let Some(collector) = &self.2 {
            collector.listen(address);
        }
        self.listening();
    }

    pub fn listening(&self) {
        if let Some(stats) = &self.0 {
            stats.ready.notify_one();
        }
    }

    pub fn task(
        &self,
        entry: Entry,
        host: Option<&str>,
        filename: Option<&str>,
        download: bool,
    ) -> Task {
        self.2
            .as_ref()
            .filter(|_| self.0.is_some())
            .map(|collector| collector.task(entry, host, filename, download))
            .unwrap_or_default()
    }

    pub fn connection(&self) -> Option<Arc<Connection>> {
        self.0.as_ref().map(|counts| {
            counts.edges.active_connections.fetch_add(1, Relaxed);
            Arc::new(Connection(counts.clone()))
        })
    }

    pub async fn periodic(&self, seconds: u32) {
        if seconds == 0 || self.1.is_none() {
            return std::future::pending().await;
        }
        self.0.as_ref().unwrap().ready.notified().await;
        loop {
            tokio::time::sleep(Duration::from_secs(seconds.into())).await;
            self.emit("running").await;
        }
    }

    pub async fn emit(&self, phase: &str) {
        let line = if let (Some(counters), Some(_)) = (&self.0, &self.1) {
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
            if tx.try_send((line, done)).is_ok() {
                let _ = written.await;
            }
        }
    }
}

pub struct Connection(Arc<Counters>);

impl Drop for Connection {
    fn drop(&mut self) {
        self.0.edges.active_connections.fetch_sub(1, Relaxed);
    }
}

#[cfg(feature = "heap-profile")]
#[global_allocator]
static ALLOCATOR: &stats_alloc::StatsAlloc<std::alloc::System> = &stats_alloc::INSTRUMENTED_SYSTEM;
