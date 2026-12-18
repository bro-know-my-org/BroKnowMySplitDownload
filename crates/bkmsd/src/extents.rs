use anyhow::{Result, ensure};
use bytes::Bytes;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashMap},
    fs::{self, File},
    io::{Read, Write},
    ops::Range,
    path::PathBuf,
};
use tempfile::Builder;

// Bound the index even when a client requests thousands of tiny ranges.
const MAX_FILES: usize = 16_384;
const MAX_EXTENT: u64 = 128 << 20;

struct Extent {
    end: u64,
    id: u64,
    path: PathBuf,
}

pub struct Store {
    dir: PathBuf,
    _lock: File,
    index: HashMap<String, BTreeMap<u64, Extent>>,
    oldest: BTreeMap<u64, (String, u64)>,
    used: u64,
    limit: u64,
    next: u64,
    // Only partial reads reuse the last verified extent. IDs are unique within this store.
    last_partial: Option<(u64, Box<[u8]>)>,
}

fn hex(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
}

fn checksum(key: &str, start: u64, data: &[u8]) -> String {
    let hash = Sha256::new()
        .chain_update(key)
        .chain_update(start.to_be_bytes())
        .chain_update(data);
    format!("{:x}", hash.finalize())
}

impl Store {
    pub fn open(dir: PathBuf, limit: u64) -> Result<Self> {
        fs::create_dir_all(&dir)?;
        let lock = File::options()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(dir.join(".lock"))?;
        lock.try_lock()?;
        let mut store = Self {
            dir,
            _lock: lock,
            index: HashMap::new(),
            oldest: BTreeMap::new(),
            used: 0,
            limit,
            next: 0,
            last_partial: None,
        };
        for entry in fs::read_dir(&store.dir)? {
            let entry = entry?;
            if !entry.file_type()?.is_file() {
                continue;
            }
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if name.starts_with(".pending-") {
                fs::remove_file(entry.path())?;
                continue;
            }
            let parts: Vec<_> = name.split('.').collect();
            let [id, key, start, end, digest] = parts.as_slice() else {
                continue;
            };
            let (Ok(id), Ok(start), Ok(end)) =
                (id.parse::<u64>(), start.parse::<u64>(), end.parse::<u64>())
            else {
                continue;
            };
            if !hex(key) || !hex(digest) {
                continue;
            }
            if start >= end
                || end - start > MAX_EXTENT
                || entry.metadata()?.len() != end - start
                || id == u64::MAX
                || store.oldest.contains_key(&id)
                || store.index.get(*key).is_some_and(|m| {
                    m.range(..end)
                        .next_back()
                        .is_some_and(|(_, e)| e.end > start)
                })
            {
                fs::remove_file(entry.path())?;
                continue;
            }
            store.track(
                key,
                start,
                Extent {
                    end,
                    id,
                    path: entry.path(),
                },
            );
        }
        store.evict(0, None)?;
        Ok(store)
    }

    fn track(&mut self, key: &str, start: u64, extent: Extent) {
        self.used += extent.end - start;
        self.next = self.next.max(extent.id + 1);
        self.oldest.insert(extent.id, (key.into(), start));
        self.index
            .entry(key.into())
            .or_default()
            .insert(start, extent);
    }

    fn remove(&mut self, key: &str, start: u64) -> Result<()> {
        let map = self.index.get_mut(key).unwrap();
        let extent = &map[&start];
        if let Err(err) = fs::remove_file(&extent.path)
            && err.kind() != std::io::ErrorKind::NotFound
        {
            return Err(err.into());
        }
        self.used -= extent.end - start;
        self.oldest.remove(&extent.id);
        if self
            .last_partial
            .as_ref()
            .is_some_and(|(id, _)| *id == extent.id)
        {
            self.last_partial = None;
        }
        map.remove(&start);
        if map.is_empty() {
            self.index.remove(key);
        }
        Ok(())
    }

    fn evict(&mut self, incoming: u64, protected: Option<(&str, &Range<u64>)>) -> Result<()> {
        let mut cursor = 0;
        while self.used > self.limit - incoming
            || self.oldest.len() + usize::from(incoming > 0) > MAX_FILES
        {
            // Prefer FIFO outside the current scan's tail. File count and
            // byte limits remain hard bounds even when every entry is protected.
            let victim = self.oldest.range(cursor..).find(|(_, (key, start))| {
                protected.is_none_or(|(target, tail)| {
                    key != target || !tail.contains(start) || self.index[key][start].end > tail.end
                })
            });
            let (key, start) = match victim {
                Some((&id, entry)) => {
                    cursor = id;
                    entry.clone()
                }
                None => {
                    cursor = u64::MAX;
                    self.oldest.first_key_value().unwrap().1.clone()
                }
            };
            self.remove(&key, start)?;
        }
        Ok(())
    }

    pub fn lookup(&mut self, key: &str, span: Range<u64>) -> Result<Result<Bytes, u64>> {
        let Some(map) = self.index.get(key) else {
            return Ok(Err(span.end));
        };
        if span.is_empty() {
            return Ok(Err(span.end));
        }
        let gap = map
            .range(span.start + 1..)
            .next()
            .map_or(span.end, |(&pos, _)| pos.min(span.end));
        if let Some((&start, extent)) = map.range(..=span.start).next_back()
            && extent.end > span.start
        {
            let from = (span.start - start) as usize;
            let to = (span.end.min(extent.end) - start) as usize;
            let partial = from != 0 || span.end < extent.end;
            if partial
                && let Some((id, data)) = &self.last_partial
                && *id == extent.id
            {
                return Ok(Ok(Bytes::copy_from_slice(&data[from..to])));
            }
            let read = || -> std::io::Result<_> {
                let mut data = Vec::with_capacity((extent.end - start) as usize);
                File::open(&extent.path)?
                    .take(extent.end - start + 1)
                    .read_to_end(&mut data)?;
                Ok(data)
            };
            match read() {
                Ok(data)
                    if data.len() as u64 == extent.end - start
                        && extent.path.extension().unwrap()
                            == checksum(key, start, &data).as_str() =>
                {
                    if !partial {
                        return Ok(Ok(data.into()));
                    }
                    // Downstream readers must not pin a whole extent for a tiny response.
                    let slice = Bytes::copy_from_slice(&data[from..to]);
                    if data.len() <= 1 << 20 {
                        self.last_partial = Some((extent.id, data.into_boxed_slice()));
                    }
                    return Ok(Ok(slice));
                }
                Err(err) if err.kind() != std::io::ErrorKind::NotFound => return Err(err.into()),
                _ => self.remove(key, start)?,
            }
        }
        Ok(Err(gap))
    }

    #[cfg(test)]
    pub fn insert(&mut self, key: &str, start: u64, data: Bytes) -> Result<()> {
        self.insert_for_scan(key, start, data, None)
    }

    pub fn insert_for_scan(
        &mut self,
        key: &str,
        start: u64,
        data: Bytes,
        tail: Option<Range<u64>>,
    ) -> Result<()> {
        let len = data.len() as u64;
        if len == 0 || len > self.limit {
            return Ok(());
        }
        ensure!(hex(key) && len <= MAX_EXTENT && self.next < u64::MAX);
        let end = start
            .checked_add(len)
            .ok_or_else(|| anyhow::anyhow!("extent overflow"))?;
        ensure!(
            !self.index.get(key).is_some_and(|m| m
                .range(..end)
                .next_back()
                .is_some_and(|(_, e)| e.end > start)),
            "overlapping cache insertion"
        );
        let id = self.next;
        let path = self.dir.join(format!(
            "{id}.{key}.{start}.{end}.{}",
            checksum(key, start, &data)
        ));
        let mut tmp = Builder::new().prefix(".pending-").tempfile_in(&self.dir)?;
        tmp.write_all(&data)?;
        tmp.as_file().sync_all()?;
        self.evict(len, tail.as_ref().map(|span| (key, span)))?;
        tmp.persist(&path)?;
        self.track(key, start, Extent { end, id, path });
        #[cfg(unix)]
        File::open(&self.dir)?.sync_all()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    const KEY: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

    #[test]
    fn restart_lock_and_gaps() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let open = || Store::open(dir.path().into(), 10);
        let mut store = open()?;
        assert!(open().is_err());
        store.insert(KEY, 8, "xyz".into())?;
        store.insert(KEY, 2, "abc".into())?;
        drop(store);
        let mut store = open()?;
        assert_eq!(store.lookup(KEY, 0..10)?, Err(2));
        assert_eq!(store.lookup(KEY, 3..10)?, Ok("bc".into()));
        assert_eq!(store.lookup(KEY, 5..12)?, Err(8));
        assert_eq!(store.lookup(KEY, 8..9)?, Ok("x".into()));
        Ok(())
    }

    #[test]
    fn partial_reads_reuse_verified_bytes_until_invalidation() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mut store = Store::open(dir.path().into(), 3)?;
        store.insert(KEY, 2, "abc".into())?;
        assert_eq!(store.lookup(KEY, 2..3)?, Ok("a".into()));
        fs::write(&store.index[KEY][&2].path, "XXX")?;
        assert_eq!(store.lookup(KEY, 3..5)?, Ok("bc".into()));
        assert_eq!(store.lookup(KEY, 2..5)?, Err(5));
        assert!(store.last_partial.is_none());
        store.insert(KEY, 2, "xyz".into())?;
        assert_eq!(store.lookup(KEY, 3..4)?, Ok("y".into()));
        store.insert(KEY, 5, "abc".into())?;
        assert!(store.last_partial.is_none());
        assert_eq!(store.lookup(KEY, 3..4)?, Err(4));
        Ok(())
    }

    #[test]
    fn corruption_invalidates_whole_extent() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mut store = Store::open(dir.path().into(), 10)?;
        store.insert(KEY, 2, "abc".into())?;
        fs::write(&store.index[KEY][&2].path, "abX")?;
        assert_eq!(store.lookup(KEY, 2..3)?, Err(3));
        assert_eq!(store.used, 0);
        Ok(())
    }

    #[test]
    fn oldest_evicted_on_insert_and_open() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mut store = Store::open(dir.path().into(), 4)?;
        for start in [4, 2, 0] {
            store.insert(KEY, start, "ab".into())?;
        }
        assert_eq!(store.lookup(KEY, 4..6)?, Err(6));
        drop(store);
        let mut store = Store::open(dir.path().into(), 2)?;
        assert_eq!(store.lookup(KEY, 2..4)?, Err(4));
        assert_eq!(store.lookup(KEY, 0..2)?, Ok("ab".into()));
        Ok(())
    }
}
