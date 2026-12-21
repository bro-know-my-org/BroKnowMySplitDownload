//! Poll atomic counters outside the transfer path and persist bounded batches.
use super::{
    collector::Collector,
    model::TaskRecord,
    model::{Entry, Metrics, Mode, StorageState, now_millis},
    paths,
    store::{MetricSample, Retention, Store, WriteOutcome},
};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicI64, Ordering::Relaxed},
    },
    thread,
    time::Duration,
};
use tokio::{
    sync::{mpsc, oneshot, watch},
    task::JoinHandle,
};

const UNINITIALIZED: i64 = -1;

pub struct Runtime {
    stop: Option<oneshot::Sender<()>>,
    sampling: Option<JoinHandle<bool>>,
    ipc: Option<(watch::Sender<bool>, JoinHandle<()>)>,
}

impl Runtime {
    pub fn start(collector: Option<Arc<Collector>>) -> Self {
        let mut runtime = Self {
            stop: None,
            sampling: None,
            ipc: None,
        };
        let Some(collector) = collector else {
            return runtime;
        };
        let Ok(root) = paths::root(&collector.settings, Default::default()) else {
            collector.set_storage(StorageState::Unavailable);
            return runtime;
        };
        {
            let root = root.clone();
            let stats = collector.clone();
            let (stop, mut stopping) = watch::channel(false);
            let task = tokio::spawn(async move {
                if stats.entry() == Entry::Download {
                    // Avoid creating a registration for short, noninteractive downloads.
                    if pause_ipc(&mut stopping, stats.settings.sample_secs).await {
                        return;
                    }
                }
                loop {
                    let prepared = tokio::task::spawn_blocking({
                        let root = root.clone();
                        move || paths::prepare_dir(&root, true, Default::default())
                    })
                    .await;
                    if *stopping.borrow() {
                        return;
                    }
                    if matches!(prepared, Ok(Ok(true))) {
                        let stats = stats.clone();
                        let _ =
                            super::ipc::serve(&root, &mut stopping, move || stats.snapshot()).await;
                    }
                    if pause_ipc(&mut stopping, 2).await {
                        return;
                    }
                }
            });
            runtime.ipc = Some((stop, task));
        }
        if collector.settings.mode == Mode::Off {
            collector.set_storage(StorageState::Disabled);
            return runtime;
        }
        let (stop, stopping) = oneshot::channel();
        let (send, receive) = mpsc::channel(2);
        let generation = Arc::new(AtomicI64::new(UNINITIALIZED));
        if thread::Builder::new()
            .name("bkmsd-stats-db".into())
            .spawn({
                let collector = collector.clone();
                let generation = generation.clone();
                move || write(root, collector, generation, receive)
            })
            .is_err()
        {
            collector.set_storage(StorageState::Unavailable);
            return runtime;
        }
        runtime.stop = Some(stop);
        runtime.sampling = Some(tokio::spawn(sample(collector, send, generation, stopping)));
        runtime
    }

    pub async fn finish(mut self) {
        if let Some((stop, ipc)) = self.ipc.take() {
            let _ = stop.send(true);
            let _ = ipc.await;
        }
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(mut done) = self.sampling.take() {
            match tokio::time::timeout(Duration::from_secs(3), &mut done).await {
                Ok(Ok(true)) => {}
                Ok(_) => report("Statistics final batch was not saved").await,
                Err(_) => {
                    done.abort();
                    report("Statistics final flush reached its time limit").await;
                }
            }
        }
    }
}

async fn pause_ipc(stopping: &mut watch::Receiver<bool>, seconds: u64) -> bool {
    tokio::select! {
        biased;
        _ = stopping.wait_for(|&stop| stop) => true,
        _ = tokio::time::sleep(Duration::from_secs(seconds)) => false,
    }
}

async fn report(message: &'static str) {
    let (sent, done) = oneshot::channel();
    let _ = thread::Builder::new().spawn(move || {
        use std::io::Write;
        let _ = writeln!(std::io::stderr(), "{message}");
        let _ = sent.send(());
    });
    let _ = tokio::time::timeout(Duration::from_millis(100), done).await;
}

impl Drop for Runtime {
    fn drop(&mut self) {
        // Dropping the watch sender also shuts down IPC.
        if let Some(sampling) = self.sampling.take() {
            sampling.abort();
        }
    }
}

struct Save {
    generation: i64,
    metrics: Vec<MetricSample>,
    tasks: Vec<TaskRecord>,
    done: Option<oneshot::Sender<bool>>,
}

fn open(root: &Path, collector: &Collector) -> anyhow::Result<Store> {
    paths::prepare(root, true, Default::default())?;
    let root = root.canonicalize()?;
    paths::create_database_file(&root)?;
    let mut store = Store::writer(&root.join(paths::DATABASE), collector.settings.max_db_mib)?;
    store.maintain(retention(collector))?;
    Ok(store)
}

fn retention(collector: &Collector) -> Retention {
    Retention {
        task_days: collector.settings.history_days,
        error_days: collector.settings.error_days,
        domain_days: collector.settings.domain_days,
    }
}

fn write(
    root: PathBuf,
    collector: Arc<Collector>,
    generation: Arc<AtomicI64>,
    mut receive: mpsc::Receiver<Save>,
) {
    let mut store = None;
    let reopen = |store: &mut Option<Store>| {
        let db = open(&root, &collector).and_then(|db| {
            generation.store(db.generation()?, Relaxed);
            Ok(db)
        });
        collector.set_storage(if db.is_ok() {
            StorageState::Ready
        } else {
            StorageState::Unavailable
        });
        *store = db.ok();
    };
    reopen(&mut store);
    let mut retry_at = std::time::Instant::now() + Duration::from_secs(15);
    while let Some(mut save) = receive.blocking_recv() {
        if store.is_none()
            && (std::time::Instant::now() >= retry_at
                || !save.metrics.is_empty()
                || !save.tasks.is_empty())
        {
            reopen(&mut store);
            retry_at = std::time::Instant::now() + Duration::from_secs(15);
        }
        let mut saved = true;
        if !save.metrics.is_empty() || !save.tasks.is_empty() {
            let count = (save.tasks.len() + save.metrics.len()) as u64;
            let result = store.as_mut().map(|db| -> anyhow::Result<_> {
                if save.generation == UNINITIALIZED {
                    save.generation = generation.load(Relaxed);
                }
                let mut batch = db.batch(save.generation, retention(&collector))?;
                batch.metrics = save.metrics;
                batch.tasks = save.tasks;
                let result = db.write(&batch);
                if let Ok(current) = db.generation() {
                    generation.store(current, Relaxed);
                }
                result
            });
            match result {
                Some(Ok(WriteOutcome::Applied | WriteOutcome::Duplicate)) => {
                    collector.set_storage(StorageState::Ready);
                }
                Some(Ok(WriteOutcome::StaleGeneration)) => {}
                Some(Ok(WriteOutcome::Expired)) => {
                    saved = false;
                    collector
                        .counts
                        .edges
                        .dropped_records
                        .fetch_add(count, Relaxed);
                }
                _ => {
                    saved = false;
                    collector.set_storage(StorageState::Unavailable);
                    collector
                        .counts
                        .edges
                        .dropped_records
                        .fetch_add(count, Relaxed);
                    store = None;
                }
            }
        }
        if let Some(store) = store.as_mut() {
            if let Ok(current) = store.generation() {
                generation.store(current, Relaxed);
            }
            if store.maintain(retention(&collector)).is_err() {
                collector.set_storage(StorageState::Unavailable);
            } else {
                collector.set_storage(StorageState::Ready);
            }
        }
        if let Some(done) = save.done {
            drop(store.take());
            let _ = done.send(saved);
            break;
        }
    }
}

async fn sample(
    collector: Arc<Collector>,
    send: mpsc::Sender<Save>,
    generation: Arc<AtomicI64>,
    mut stop: oneshot::Receiver<()>,
) -> bool {
    let mut timer = tokio::time::interval(Duration::from_secs(collector.settings.sample_secs));
    timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut flush = tokio::time::interval(Duration::from_secs(collector.settings.flush_secs));
    flush.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut before = Metrics::default();
    let mut bins = BTreeMap::<i64, MetricSample>::new();
    let mut sampled_at = collector.started_millis;
    let mut epoch = UNINITIALIZED;
    loop {
        let (flush_now, last, permit) = tokio::select! {
            biased;
            _ = &mut stop => (true, true, None),
            _ = flush.tick() => (true, false, None),
            permit = reserve_pressure_flush(&send, &collector) => (true, false, permit),
            _ = timer.tick() => (false, false, None),
        };
        if last {
            let deadline = tokio::time::Instant::now() + Duration::from_millis(100);
            while collector.settling() && tokio::time::Instant::now() < deadline {
                tokio::time::sleep(Duration::from_millis(5)).await;
                // Leave the settled records for the final batch.
                collector.settle();
            }
        }
        let current = generation.load(Relaxed);
        if bins.is_empty() || epoch == UNINITIALIZED {
            epoch = current;
        }
        let metrics = if !flush_now || last {
            collector.sample()
        } else {
            collector.counts.metrics()
        };
        let at_millis = now_millis();
        let delta = metrics.since(before);
        let meaningful = !Metrics {
            dropped_records: 0,
            ..delta
        }
        .is_empty();
        if meaningful {
            let bin = bins
                .entry(at_millis.div_euclid(1000))
                .or_insert(MetricSample {
                    since_millis: sampled_at,
                    at_millis,
                    delta: Metrics::default(),
                });
            bin.delta.add_assign(delta);
            bin.at_millis = at_millis;
            before = metrics;
        }
        sampled_at = at_millis;
        if flush_now {
            let tasks = collector.take_records();
            let count = (tasks.len() + bins.len()) as u64;
            let mut save = Save {
                generation: epoch,
                metrics: std::mem::take(&mut bins).into_values().collect(),
                tasks,
                done: None,
            };
            if last {
                let (done, written) = oneshot::channel();
                save.done = Some(done);
                return send.send(save).await.is_ok() && written.await.unwrap_or(false);
            }
            if let Some(permit) = permit {
                permit.send(save);
            } else if send.try_send(save).is_err() {
                collector
                    .counts
                    .edges
                    .dropped_records
                    .fetch_add(count, Relaxed);
            }
        }
    }
}

async fn reserve_pressure_flush<'a>(
    send: &'a mpsc::Sender<Save>,
    collector: &Collector,
) -> Option<mpsc::Permit<'a, Save>> {
    let permit = send.reserve().await.ok();
    collector.flush_under_pressure().await;
    permit
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::stats::config::Settings;
    use futures_util::FutureExt;

    #[tokio::test]
    async fn pressure_flush_wakes_when_the_writer_frees_capacity() {
        let collector = Arc::new(Collector::new(
            Settings::default(),
            Default::default(),
            Entry::Serve,
        ));
        let (send, mut receive) = mpsc::channel(1);
        assert!(
            send.try_send(Save {
                generation: 0,
                metrics: Vec::new(),
                tasks: Vec::new(),
                done: None,
            })
            .is_ok()
        );
        let mut flush = std::pin::pin!(reserve_pressure_flush(&send, &collector));
        assert!(flush.as_mut().now_or_never().is_none());

        for _ in 0..512 {
            collector.task(Entry::Serve, None, None, true).finish(None);
        }
        assert!(flush.as_mut().now_or_never().is_none());
        receive.try_recv().unwrap();
        let permit = tokio::time::timeout(Duration::from_secs(1), flush)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(collector.take_records().len(), 512);
        drop(permit);
    }
}
