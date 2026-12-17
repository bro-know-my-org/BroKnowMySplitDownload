//! Only the contiguous, flushed prefix is a checkpoint. Never infer coverage from file length.
use crate::cache::Entry;
use anyhow::{Result, ensure};
use bkmsd_core::Prefix;
use bytes::Bytes;
use http::{HeaderValue, header};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File},
    io::{Read, Write},
    path::PathBuf,
    sync::Arc,
};
use tempfile::NamedTempFile;
use tokio::task::spawn_blocking;
use url::Url;

#[derive(Serialize, Deserialize)]
struct Record {
    resource: String,
    etag: Vec<u8>,
    total: u64,
    bytes: u64,
    hash: String,
}

fn resource(url: &Url) -> String {
    format!("{:x}", Sha256::digest(url.as_str()))
}

pub struct Checkpoint {
    path: PathBuf,
    _lock: Arc<File>,
    record: Option<Record>,
    file: Option<File>,
    hash: Sha256,
}

impl Checkpoint {
    pub async fn load(entry: &Entry) -> Result<Self> {
        let mut state = Self {
            path: entry.path.clone(),
            _lock: entry.lock.clone(),
            record: None,
            file: None,
            hash: Sha256::new(),
        };
        spawn_blocking(move || {
            // Invalid or torn state is a miss. Keep it untouched until a new response arrives.
            if let Ok((record, hash, file)) = state.read() {
                state.record = Some(record);
                state.hash = hash;
                state.file = Some(file);
            }
            state
        })
        .await
        .map_err(Into::into)
    }

    fn read(&self) -> Result<(Record, Sha256, File)> {
        let meta = File::open(self.path.with_extension("resume"))?;
        let record: Record = serde_json::from_reader(meta.take(128 * 1024))?;
        ensure!(
            record.bytes > 0 && record.bytes < record.total,
            "invalid prefix"
        );
        let mut file = File::options()
            .read(true)
            .write(true)
            .open(self.path.with_extension("part"))?;
        ensure!(file.metadata()?.len() >= record.bytes, "short prefix");
        let mut hash = Sha256::new();
        let n = std::io::copy(&mut (&mut file).take(record.bytes), &mut hash)?;
        ensure!(
            n == record.bytes && format!("{:x}", hash.clone().finalize()) == record.hash,
            "damaged prefix"
        );
        Ok((record, hash, file))
    }

    pub fn prefix(&self, url: &Url) -> Option<Prefix> {
        let r = self.record.as_ref()?;
        if resource(url) != r.resource {
            return None;
        }
        Some(Prefix {
            bytes: r.bytes,
            total: r.total,
            etag: HeaderValue::from_bytes(&r.etag).ok()?,
        })
    }

    pub async fn begin(
        mut self,
        url: &Url,
        response: &http::Response<bkmsd_core::Body>,
    ) -> Result<(Self, u64, Sha256)> {
        if response.status() == 206 {
            let prefix = self
                .prefix(url)
                .ok_or_else(|| anyhow::anyhow!("unexpected suffix"))?;
            return spawn_blocking(move || {
                self.file.as_ref().unwrap().set_len(prefix.bytes)?;
                let hash = self.hash.clone();
                Ok((self, prefix.bytes, hash))
            })
            .await?;
        }
        self.record = if response
            .extensions()
            .get::<bkmsd_core::Stats>()
            .is_some_and(|s| s.decision == "parallel")
        {
            Some(Record {
                resource: resource(url),
                etag: response.headers()[header::ETAG].as_bytes().to_vec(),
                total: response.headers()[header::CONTENT_LENGTH]
                    .to_str()?
                    .parse()?,
                bytes: 0,
                hash: String::new(),
            })
        } else {
            None
        };
        spawn_blocking(move || {
            self.file = None;
            let _ = fs::remove_file(self.path.with_extension("resume"));
            let temp = NamedTempFile::new_in(self.path.parent().unwrap())?;
            self.file = Some(temp.persist(self.path.with_extension("part"))?);
            Ok((self, 0, Sha256::new()))
        })
        .await?
    }

    pub async fn append(mut self, data: Bytes, end: u64, hash: Sha256) -> Result<Self> {
        spawn_blocking(move || {
            let file = self.file.as_mut().unwrap();
            file.write_all(&data)?;
            if let Some(r) = &mut self.record
                && end < r.total
                && (r.bytes == 0 || end - r.bytes >= 1 << 20)
            {
                file.sync_data()?;
                r.bytes = end;
                r.hash = format!("{:x}", hash.finalize());
                let mut temp = NamedTempFile::new_in(self.path.parent().unwrap())?;
                serde_json::to_writer(&mut temp, r)?;
                temp.as_file().sync_all()?;
                temp.persist(self.path.with_extension("resume"))?;
            }
            Ok(self)
        })
        .await?
    }
}

pub fn finish(entry: &Entry, expected: &str, digest: &str) -> Result<()> {
    let part = entry.path.with_extension("part");
    if expected.eq_ignore_ascii_case(digest) {
        fs::rename(part, &entry.path)?;
    } else {
        let _ = fs::remove_file(entry.path.with_extension("resume"));
        let _ = fs::remove_file(part);
        anyhow::bail!("SHA-256 mismatch, got {digest}");
    }
    let _ = fs::remove_file(entry.path.with_extension("resume"));
    Ok(())
}
