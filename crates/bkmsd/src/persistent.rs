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
use tokio::{sync::Mutex as Gate, task::spawn_blocking};

pub struct Persistent {
    store: Arc<Mutex<Store>>,
    gates: Vec<Arc<Gate<()>>>,
    block: u64,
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
            store: Arc::new(Mutex::new(store)),
            gates: (0..1024).map(|_| Arc::new(Gate::new(()))).collect(),
            block: segment as u64,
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
        let identity = share_policy::key(&req)?;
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
            let block = span.start / self.block;
            ensure!(
                (span.end - 1) / self.block == block,
                "unaligned reservation"
            );
            let stripe = (u64::from_str_radix(&key[..16], 16)? ^ block) as usize % self.gates.len();
            let guard = Arc::new(self.gates[stripe].clone().lock_owned().await);
            let len = (span.end - span.start) as usize;
            let mut assembled = Vec::new();
            while !span.is_empty() {
                let range = span.clone();
                let id = key.to_owned();
                let data = match self.disk(move |store| store.lookup(&id, range)).await? {
                    Ok(bytes) => bytes,
                    Err(end) => {
                        let start = span.start;
                        let (bytes, allowed) = source.fetch_gap(start..end).await?;
                        if allowed {
                            let id = key.to_owned();
                            let payload = bytes.clone();
                            // Cancellation may detach blocking writes. Keep the reservation
                            // until publication finishes, even if the last reader disappears.
                            let hold = guard.clone();
                            self.disk(move |store| {
                                let _hold = hold;
                                store.insert(&id, start, payload)
                            })
                            .await?;
                        }
                        bytes
                    }
                };
                ensure!(!data.is_empty(), "empty cache extent");
                if data.len() == len {
                    return Ok(data);
                }
                span.start += data.len() as u64;
                assembled.extend_from_slice(&data);
            }
            Ok(assembled.into())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
