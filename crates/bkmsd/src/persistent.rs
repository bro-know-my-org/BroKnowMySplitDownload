//! A reservation covers exactly one aligned engine block. It is acquired
//! before looking for holes and is never held across downstream consumption.
use crate::{extents::Store, share_policy};
use anyhow::{Result, ensure};
use bkmsd_core::{SegmentCache, SegmentFuture, SegmentSource};
use bytes::Bytes;
use http::{HeaderMap, Request, Uri, header::*};
use sha2::{Digest, Sha256};
use std::{
    ops::Range,
    path::PathBuf,
    sync::{Arc, Mutex},
};
use tokio::{
    sync::{Mutex as Gate, broadcast},
    task::spawn_blocking,
};

#[derive(Clone)]
struct Fill {
    key: String,
    span: Range<u64>,
    bytes: Bytes,
}

struct Stripe {
    gate: Arc<Gate<()>>,
    // Only concurrent waiters see a non-resident fill. No persistent memory tier.
    fills: broadcast::Sender<Fill>,
}

pub struct Persistent {
    pub reporter: crate::telemetry::Reporter,
    store: Arc<Mutex<Store>>,
    stripes: Vec<Stripe>,
    block: u64,
    limit: u64,
}

impl Persistent {
    pub fn open(dir: PathBuf, mib: u32, segment: usize) -> Result<Self> {
        let limit = u64::from(mib) << 20;
        ensure!(
            limit >= segment as u64,
            "cache must fit at least one segment"
        );
        let store = Store::open(dir.join("bkmsd-extents-v1"), limit)?;
        Ok(Self {
            reporter: Default::default(),
            store: Arc::new(Mutex::new(store)),
            stripes: (0..1024)
                .map(|_| Stripe {
                    gate: Arc::new(Gate::new(())),
                    fills: broadcast::channel(1).0,
                })
                .collect(),
            block: segment as u64,
            limit,
        })
    }

    async fn disk<T: Send + 'static>(
        &self,
        op: impl FnOnce(&mut Store) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let store = self.store.clone();
        spawn_blocking(move || op(&mut store.lock().unwrap())).await?
    }
}

impl SegmentCache for Persistent {
    fn key(&self, uri: &Uri, request: &HeaderMap, probe: &HeaderMap, total: u64) -> Option<String> {
        if !self.allows(probe) {
            return None;
        }
        let mut req = Request::get(uri).body(()).ok()?;
        *req.headers_mut() = request.clone();
        req.headers_mut().remove(RANGE);
        let identity = share_policy::persistent_key(&req)?;
        let hash = Sha256::new()
            .chain_update(identity.as_bytes())
            .chain_update([0])
            .chain_update(total.to_be_bytes())
            .chain_update(probe.get(ETAG)?.as_bytes());
        Some(format!("{:x}", hash.finalize()))
    }

    fn allows(&self, response: &HeaderMap) -> bool {
        share_policy::cacheable(response).is_some()
    }

    fn read<'a>(
        &'a self,
        key: &'a str,
        mut span: Range<u64>,
        source: &'a dyn SegmentSource,
    ) -> SegmentFuture<'a, Bytes> {
        Box::pin(async move {
            use std::sync::atomic::Ordering::Relaxed;
            let block = span.start / self.block;
            ensure!(
                (span.end - 1) / self.block == block,
                "unaligned reservation"
            );
            let stripe =
                (u64::from_str_radix(&key[..16], 16)? ^ block) as usize % self.stripes.len();
            let stripe = &self.stripes[stripe];
            let len = (span.end - span.start) as usize;
            // A sequential scan larger than the budget would evict its own
            // warm tail before reaching it. Still read existing prefix hits.
            let tail = source
                .request_span()
                .filter(|r| r.end - r.start > self.limit)
                .map(|r| r.end - self.limit..r.end);
            let retain_from = tail.as_ref().map_or(0, |r| r.start);
            let mut pending = (span.start < retain_from).then(|| stripe.fills.subscribe());
            let guard = Arc::new(stripe.gate.clone().lock_owned().await);
            if let Some(mut rx) = pending.take()
                && let Ok(fill) = rx.try_recv()
                && fill.key == key
                && fill.span == span
            {
                if let Some(stats) = &self.reporter.0 {
                    stats.shared_bytes.fetch_add(len as u64, Relaxed);
                }
                return Ok(fill.bytes);
            }
            let original = span.clone();
            let mut shareable = span.start < retain_from;
            let mut assembled = Vec::new();
            let bytes = loop {
                let range = span.clone();
                let id = key.to_owned();
                let data = match self.disk(move |store| store.lookup(&id, range)).await? {
                    Ok(bytes) => {
                        if let Some(stats) = &self.reporter.0 {
                            stats.cache_hit_bytes.fetch_add(bytes.len() as u64, Relaxed);
                        }
                        bytes
                    }
                    Err(end) => {
                        let start = span.start;
                        // Bound scratch space when a gap must be copied into a
                        // partially cached segment. Whole misses stay zero-copy.
                        let end = if start == original.start && end == original.end {
                            end
                        } else {
                            end.min(start.saturating_add(1 << 20))
                        };
                        let (bytes, allowed) = source.fetch_gap(start..end).await?;
                        shareable &= allowed;
                        if allowed && end > retain_from {
                            let start_to_store = start.max(retain_from);
                            let id = key.to_owned();
                            let payload = bytes.slice((start_to_store - start) as usize..);
                            // Cancellation may detach blocking writes. Keep the reservation
                            // until publication finishes, even if the last reader disappears.
                            let hold = guard.clone();
                            let protected = tail.clone();
                            let stats = self.reporter.0.clone();
                            self.disk(move |store| {
                                let _hold = hold;
                                store.insert_for_scan(&id, start_to_store, payload, protected)?;
                                if let Some(stats) = stats {
                                    stats
                                        .cache_write_bytes
                                        .fetch_add(end - start_to_store, Relaxed);
                                }
                                Ok(())
                            })
                            .await?;
                        }
                        bytes
                    }
                };
                ensure!(!data.is_empty(), "empty cache extent");
                if data.len() == len {
                    break data;
                }
                span.start += data.len() as u64;
                if assembled.is_empty() {
                    assembled.reserve_exact(len);
                }
                assembled.extend_from_slice(&data);
                if span.is_empty() {
                    break assembled.into();
                }
            };
            if shareable && stripe.fills.receiver_count() > 0 {
                let _ = stripe.fills.send(Fill {
                    key: key.to_owned(),
                    span: original,
                    bytes: bytes.clone(),
                });
            }
            Ok(bytes)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn oversized_prefix_is_shared_only_with_current_waiters() -> Result<()> {
        use std::sync::atomic::{AtomicUsize, Ordering};
        struct Source(AtomicUsize, bool);
        impl SegmentSource for Source {
            fn request_span(&self) -> Option<Range<u64>> {
                Some(0..(1 << 20) + 2)
            }
            fn fetch_gap(&self, gap: Range<u64>) -> SegmentFuture<'_, (Bytes, bool)> {
                self.0.fetch_add(1, Ordering::Relaxed);
                Box::pin(async move {
                    assert_eq!(gap, 0..2);
                    Ok(("ab".into(), self.1))
                })
            }
        }
        let dir = tempfile::tempdir()?;
        let cache = Persistent::open(dir.path().into(), 1, 1024)?;
        let key = "a".repeat(64);
        cache.store.lock().unwrap().insert(&key, 2, "c".into())?;
        for allowed in [true, false] {
            let source = Source(AtomicUsize::new(0), allowed);
            let read = || cache.read(&key, 0..3, &source);
            let (left, right) = tokio::join!(read(), read());
            assert_eq!(left?, "abc");
            assert_eq!(right?, "abc");
            let expected = if allowed { 1 } else { 2 };
            assert_eq!(source.0.load(Ordering::Relaxed), expected);
            assert_eq!(read().await?, "abc");
            assert_eq!(source.0.load(Ordering::Relaxed), expected + 1);
        }
        Ok(())
    }

    #[test]
    fn version_and_representation_isolation() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let cache = Persistent::open(dir.path().into(), 1, 1024)?;
        let uri = "https://example.org/a".parse()?;
        let mut req = HeaderMap::new();
        let mut probe = HeaderMap::new();
        probe.insert(ETAG, "\"v1\"".parse()?);
        let base = cache.key(&uri, &req, &probe, 50).unwrap();
        req.insert(RANGE, "bytes=2-9".parse()?);
        assert_eq!(cache.key(&uri, &req, &probe, 50).unwrap(), base);
        assert_ne!(cache.key(&uri, &req, &probe, 51).unwrap(), base);
        assert!(
            cache
                .key(&"https://example.org/a?q".parse()?, &req, &probe, 50)
                .is_none()
        );
        for name in [COOKIE, AUTHORIZATION, IF_RANGE] {
            let mut private = req.clone();
            private.insert(name, "value".parse()?);
            assert!(cache.key(&uri, &private, &probe, 50).is_none());
        }
        probe.insert(ETAG, "\"v2\"".parse()?);
        assert_ne!(cache.key(&uri, &req, &probe, 50).unwrap(), base);
        probe.insert(CACHE_CONTROL, "no-store".parse()?);
        assert!(!cache.allows(&probe));
        assert!(cache.key(&uri, &req, &probe, 50).is_none());
        Ok(())
    }
}
