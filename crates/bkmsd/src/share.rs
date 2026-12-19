//! One ordered upstream writer, independent readers of its flushed prefix.
use crate::{share_policy, stats::model::ErrorKind};
use anyhow::{Context, Result, ensure};
use bkmsd_core::{Body, Engine};
use bytes::Bytes;
use http::{HeaderMap, Request, Response};
use http_body_util::{BodyExt, StreamBody};
use hyper::body::{Body as _, Frame, Incoming};
use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{Arc, Mutex},
};
use tempfile::NamedTempFile;
use tokio::{
    fs::File,
    io::AsyncReadExt,
    sync::{OwnedSemaphorePermit, Semaphore, oneshot, watch},
    task::spawn_blocking,
};

#[derive(Clone)]
pub struct Pool {
    pub reporter: crate::telemetry::Reporter,
    dir: PathBuf,
    budget: Arc<Semaphore>,
    active: Arc<Mutex<HashMap<String, watch::Sender<State>>>>,
}

struct Spool {
    file: NamedTempFile,
    headers: HeaderMap,
    len: u64,
    demand: watch::Sender<u64>,
    _reservation: OwnedSemaphorePermit,
    private: Mutex<Option<(Bytes, Body)>>,
    stats: Option<bkmsd_core::Stats>,
}

#[derive(Clone)]
enum State {
    Pending,
    Failed(Option<(Arc<Spool>, u64)>, crate::stats::model::ErrorKind),
    Bypass,
    Ready(Arc<Spool>, u64),
    Private(Arc<Spool>, u64, bkmsd_core::Sharing),
}

struct Flight {
    pool: Pool,
    key: String,
    tx: watch::Sender<State>,
}

impl Drop for Flight {
    fn drop(&mut self) {
        self.unregister()
    }
}
impl Flight {
    fn unregister(&self) {
        let mut active = self.pool.active.lock().unwrap();
        if active
            .get(&self.key)
            .is_some_and(|s| s.same_channel(&self.tx))
        {
            active.remove(&self.key);
        }
    }
}

impl Pool {
    pub fn new(dir: PathBuf, mib: u32) -> Result<Self> {
        ensure!(
            mib > 0 && mib as usize <= Semaphore::MAX_PERMITS,
            "invalid shared spool budget"
        );
        std::fs::create_dir_all(&dir)?;
        NamedTempFile::new_in(&dir)?;
        Ok(Self {
            reporter: Default::default(),
            dir,
            budget: Arc::new(Semaphore::new(mib as usize)),
            active: Default::default(),
        })
    }

    pub async fn forward(
        &self,
        engine: &Engine,
        req: Request<Incoming>,
        task: &crate::stats::collector::Task,
    ) -> Result<Response<Body>> {
        let passthrough = |req| async move {
            if task.tracked() {
                engine.forward_tracked(req, task.stats()).await
            } else {
                engine.forward(req).await
            }
        };
        let Some(key) = share_policy::key(&req).filter(|_| req.body().is_end_stream()) else {
            return passthrough(req).await;
        };
        let (mut rx, original) = {
            let mut active = self.active.lock().unwrap();
            // Subscribe first so a live writer cannot observe zero readers
            // between the liveness check and registration.
            if let Some(tx) = active.get(&key)
                && let rx = tx.subscribe()
                && tx.receiver_count() > 1
            {
                (rx, None)
            } else {
                let (tx, rx) = watch::channel(State::Pending);
                active.insert(key.clone(), tx.clone());
                let flight = Flight {
                    pool: self.clone(),
                    key,
                    tx,
                };
                let engine = engine.clone().with_share_policy(share_policy::cacheable);
                let uri = req.uri().clone();
                let headers = req.headers().clone();
                let stats = task.tracked().then(|| task.stats());
                let lifetime = task.flight_lifetime();
                let (send, original) = oneshot::channel();
                tokio::spawn(async move {
                    let tracked = stats.clone();
                    // Every waiting request and streaming body owns one receiver.
                    // An upstream error closes the channel, never replays the prefix.
                    tokio::select! {
                        _ = flight.tx.closed() => {}
                        result = async {
                            let res = match stats {
                                Some(stats) => engine.get_tracked(uri, headers, stats).await?,
                                None => engine.get(uri, headers).await?,
                            };
                            flight.publish(res, send, lifetime).await
                        } => {
                            if let Err(error) = result {
                                let fallback = if tracked.as_ref().is_some_and(|stats| stats.observation().segments > 0) {
                                    ErrorKind::Segment
                                } else if error.is::<std::io::Error>() {
                                    ErrorKind::Io
                                } else {
                                    ErrorKind::Connection
                                };
                                let reason = ErrorKind::classify(&error, fallback);
                                flight.tx.send_modify(|state| {
                                    let prefix = match state {
                                        State::Ready(spool, offset) => Some((spool.clone(), *offset)),
                                        _ => None,
                                    };
                                    *state = State::Failed(prefix, reason);
                                });
                            }
                        }
                    }
                });
                (rx, Some(original))
            }
        };
        let state = rx.wait_for(|s| !matches!(s, State::Pending)).await?.clone();
        if let State::Failed(None, error) = state {
            return Err(error.into());
        }
        if let State::Ready(spool, _)
        | State::Private(spool, ..)
        | State::Failed(Some((spool, _)), _) = state
        {
            let counters = if original.is_none() {
                self.reporter.0.clone()
            } else {
                None
            };
            return spool
                .response(rx, counters, original.is_some(), task.suffix_stats())
                .await;
        }
        // Non-shareable metadata: only the initiator may use the original response.
        match original {
            Some(res) => Ok(res.await?),
            None => passthrough(req).await,
        }
    }
}

impl Flight {
    async fn publish(
        &self,
        res: Response<Body>,
        original: oneshot::Sender<Response<Body>>,
        lifetime: Option<Arc<crate::stats::collector::Tracked>>,
    ) -> Result<()> {
        let reserved = share_policy::length(&res).and_then(|len| {
            if res
                .extensions()
                .get::<bkmsd_core::DeclaredTrailers>()
                .is_some()
            {
                return None;
            }
            let units = u32::try_from(len.div_ceil(1 << 20)).ok()?;
            Some((
                len,
                self.pool
                    .budget
                    .clone()
                    .try_acquire_many_owned(units)
                    .ok()?,
            ))
        });
        let Some((len, permit)) = reserved.filter(|_| {
            res.extensions()
                .get::<bkmsd_core::Sharing>()
                .is_none_or(|gate| gate.allowed())
        }) else {
            let _ = original.send(res);
            self.tx.send_replace(State::Bypass);
            return Ok(());
        };
        let dir = self.pool.dir.clone();
        let (file, writer) = spawn_blocking(move || {
            let file = NamedTempFile::new_in(dir)?;
            let writer = file.reopen()?;
            std::io::Result::Ok((file, writer))
        })
        .await
        .context(ErrorKind::Io)?
        .context(ErrorKind::Io)?;
        let mut writer = writer;
        let (parts, mut body) = res.into_parts();
        let (demand, mut requested) = watch::channel(0);
        let spool = Arc::new(Spool {
            file,
            headers: parts.headers,
            len,
            demand,
            _reservation: permit,
            private: Mutex::new(None),
            stats: parts.extensions.get::<bkmsd_core::Stats>().cloned(),
        });
        let mut end = 0;
        loop {
            // Bound read-ahead by the fastest consumer, even if all readers pause.
            requested.wait_for(|&n| end <= n).await?;
            let Some(frame) = body.frame().await else {
                break;
            };
            let data = frame?
                .into_data()
                .map_err(|_| anyhow::anyhow!("unexpected trailers"))?;
            ensure!(data.len() as u64 <= len - end, "oversized shared response");
            if let Some(gate) = parts.extensions.get::<bkmsd_core::Sharing>()
                && !gate.allowed()
            {
                // One reader owns the original suffix. Others resume at the
                // same validated offset without sharing or replaying bytes.
                self.unregister();
                let guarded = async_stream::try_stream! {
                    let _lifetime = lifetime;
                    while let Some(frame) = body.frame().await {
                        yield frame?;
                    }
                };
                *spool.private.lock().unwrap() =
                    Some((data, StreamBody::new(guarded).boxed_unsync()));
                self.tx
                    .send_replace(State::Private(spool, end, gate.clone()));
                return Ok(());
            }
            end += data.len() as u64;
            let hold = spool.clone();
            writer = spawn_blocking(move || {
                use std::io::Write;
                let _hold = hold;
                writer.write_all(&data)?;
                Ok::<_, std::io::Error>(writer)
            })
            .await
            .context(ErrorKind::Io)?
            .context(ErrorKind::Io)?;
            if end < len {
                self.tx.send_replace(State::Ready(spool.clone(), end));
            } else {
                break;
            }
        }
        ensure!(end == len, "truncated shared response");
        // A subsequent request must revalidate even if old readers remain.
        self.unregister();
        self.tx.send_replace(State::Ready(spool, end));
        Ok(())
    }
}

impl Spool {
    async fn response(
        self: Arc<Self>,
        mut rx: watch::Receiver<State>,
        counters: Option<Arc<crate::telemetry::Counters>>,
        original: bool,
        suffix: Option<bkmsd_core::Stats>,
    ) -> Result<Response<Body>> {
        let source = self.clone();
        let mut file = File::from_std(
            spawn_blocking(move || source.file.reopen())
                .await
                .context(ErrorKind::Io)?
                .context(ErrorKind::Io)?,
        );
        let headers = self.headers.clone();
        let stats = original.then(|| self.stats.clone()).flatten();
        let stream = async_stream::try_stream! {
            let mut pos = 0;
            while pos < self.len {
                let state = rx.wait_for(|s| matches!(s, State::Ready(_, end) if *end > pos) || matches!(s, State::Private(..) | State::Failed(..))).await.map(|s| s.clone())?;
                let end = match state {
                    State::Ready(_, end) => end,
                    State::Private(_, end, _) if pos < end => end,
                    State::Private(_, end, gate) => {
                        let original = self.private.lock().unwrap().take();
                        let mut body = if let Some((first, body)) = original {
                            yield Frame::data(first);
                            body
                        } else if let Some(stats) = &suffix {
                            gate.private_suffix_tracked(end, stats.clone())
                        } else {
                            gate.private_suffix(end)
                        };
                        while let Some(frame) = body.frame().await {
                            yield frame.map_err(|error| {
                                let kind = ErrorKind::classify(&error, ErrorKind::Segment);
                                error.context(kind)
                            })?;
                        }
                        break;
                    }
                    State::Failed(Some((_, end)), _) if pos < end => end,
                    State::Failed(_, error) => Err(error)?,
                    _ => unreachable!(),
                };
                while pos < end {
                    let mut buf = vec![0; (end - pos).min(65536) as usize];
                    file.read_exact(&mut buf).await.context(ErrorKind::Io)?;
                    if let Some(stats) = &counters {
                        stats.shared_bytes.fetch_add(buf.len() as u64, std::sync::atomic::Ordering::Relaxed);
                    }
                    pos += buf.len() as u64;
                    yield Frame::data(Bytes::from(buf));
                }
                self.demand.send_if_modified(|n| {
                    if pos <= *n {return false;}
                    *n = pos;
                    true
                });
            }
        };
        let mut response = Response::new(StreamBody::new(stream).boxed_unsync());
        *response.headers_mut() = headers;
        if let Some(stats) = stats {
            response.extensions_mut().insert(stats);
        } else if !original {
            response
                .extensions_mut()
                .insert(crate::stats::model::Method::Shared);
        }
        Ok(response)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn short_writer_fails_waiting_readers_and_releases_budget() {
        let dir = tempfile::tempdir().unwrap();
        let pool = Pool::new(dir.path().into(), 1).unwrap();
        let (tx, mut rx) = watch::channel(State::Pending);
        let flight = Flight {
            pool: pool.clone(),
            key: "test".into(),
            tx,
        };
        let res = Response::builder()
            .header("etag", "\"v1\"")
            .header("content-length", 10)
            .body(
                http_body_util::Full::new(Bytes::from_static(b"abc"))
                    .map_err(|never| match never {})
                    .boxed_unsync(),
            )
            .unwrap();
        let writer =
            tokio::spawn(async move { flight.publish(res, oneshot::channel().0, None).await });
        let state = rx
            .wait_for(|s| matches!(s, State::Ready(..)))
            .await
            .unwrap()
            .clone();
        let State::Ready(spool, _) = state else {
            unreachable!()
        };
        let mut other = spool
            .clone()
            .response(rx.clone(), None, true, None)
            .await
            .unwrap()
            .into_body();
        let mut reader = spool
            .response(rx, None, false, None)
            .await
            .unwrap()
            .into_body();
        assert_eq!(pool.budget.available_permits(), 0);
        for body in [&mut reader, &mut other] {
            let prefix = body.frame().await.unwrap().unwrap().into_data().unwrap();
            assert_eq!(prefix, "abc");
            assert!(body.frame().await.unwrap().is_err());
        }
        assert!(writer.await.unwrap().is_err());
        drop((reader, other));
        assert_eq!(pool.budget.available_permits(), 1);
        assert_eq!(dir.path().read_dir().unwrap().count(), 0);
    }
}
