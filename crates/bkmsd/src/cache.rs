use std::{
    fs::{self, File, TryLockError},
    io::{ErrorKind, Read, Write},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use anyhow::{Result, ensure};
use sha2::{Digest, Sha256};
use tempfile::NamedTempFile;
use tokio::{task::spawn_blocking, time::sleep};

pub struct Entry {
    pub(crate) path: PathBuf,
    digest: String,
    // Detached blocking copies must retain the lock even if their caller is cancelled.
    pub(crate) lock: Arc<File>,
}

pub async fn acquire(dir: &Path, digest: &str) -> Result<Entry> {
    ensure!(
        digest.len() == 64 && digest.bytes().all(|b| b.is_ascii_hexdigit()),
        "expected 64 hexadecimal SHA-256 digits"
    );
    let digest = digest.to_ascii_lowercase();
    let path = dir.join(&digest);
    let lock_path = path.with_extension("lock");
    let dir = dir.to_owned();
    let mut file = spawn_blocking(move || {
        fs::create_dir_all(dir)?;
        File::options()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(lock_path)
    })
    .await??;
    // Only one nonblocking attempt per task so cancellation stops all retries.
    loop {
        let (handle, result) = spawn_blocking(move || {
            let result = file.try_lock();
            (file, result)
        })
        .await?;
        match result {
            Ok(()) => {
                return Ok(Entry {
                    path,
                    digest,
                    lock: Arc::new(handle),
                });
            }
            Err(TryLockError::Error(e)) => return Err(e.into()),
            Err(TryLockError::WouldBlock) => {
                file = handle;
                sleep(Duration::from_millis(50)).await;
            }
        }
    }
}

fn verified_copy(mut source: File, target: &Path, digest: &str) -> Result<Option<NamedTempFile>> {
    let dir = target
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let mut temp = NamedTempFile::new_in(dir)?;
    let mut hash = Sha256::new();
    let mut buf = [0; 65536];
    loop {
        let n = source.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hash.update(&buf[..n]);
        temp.write_all(&buf[..n])?;
    }
    Ok((format!("{:x}", hash.finalize()) == digest).then_some(temp))
}

impl Entry {
    pub async fn restore(&self, output: &Path) -> Result<Option<u64>> {
        let (path, digest, lock) = (self.path.clone(), self.digest.clone(), self.lock.clone());
        let target = output.to_owned();
        let copy = spawn_blocking(move || {
            let _lock = lock;
            let source = match File::open(path) {
                Ok(file) => file,
                Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
                Err(e) => return Err(e.into()),
            };
            verified_copy(source, &target, &digest)
        })
        .await??;
        // Do not publish from a detached blocking task after cancellation.
        let Some(temp) = copy else {
            return Ok(None);
        };
        let len = temp.as_file().metadata()?.len();
        temp.persist_noclobber(output)?;
        Ok(Some(len))
    }

    pub async fn store(&self, published: &Path) -> Result<()> {
        let (path, digest, lock) = (self.path.clone(), self.digest.clone(), self.lock.clone());
        let published = published.to_owned();
        spawn_blocking(move || {
            let _lock = lock;
            let temp = verified_copy(File::open(published)?, &path, &digest)?
                .ok_or_else(|| anyhow::anyhow!("SHA-256 mismatch while caching"))?;
            temp.persist(path)?;
            Ok(())
        })
        .await?
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::time::timeout;

    #[tokio::test]
    async fn verifies_both_directions_and_preserves_existing_output() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        let data = vec![42; 130_000];
        let digest = format!("{:x}", Sha256::digest(&data));
        let entry = acquire(root, &digest).await?;
        let output = root.join("out");
        let source = root.join("source");
        assert!(entry.restore(&output).await?.is_none());
        fs::write(&entry.path, b"corrupt")?;
        assert!(entry.restore(&output).await?.is_none());
        assert!(!output.exists());
        fs::write(&source, &data)?;
        entry.store(&source).await?;
        fs::write(&source, b"changed")?;
        assert!(entry.store(&source).await.is_err());
        assert!(entry.restore(&source).await.is_err());
        assert_eq!(fs::read(source)?, b"changed");
        assert!(entry.restore(&output).await?.is_some());
        assert_eq!(fs::read(output)?, data);
        Ok(())
    }

    #[tokio::test]
    async fn locks_only_matching_digests_and_releases_after_cancellation() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        assert!(acquire(root, &"/".repeat(64)).await.is_err());
        let digest = "a".repeat(64);
        let first = acquire(root, &digest).await?;
        assert!(first.restore(&root.join("out")).await?.is_none());
        let limit = Duration::from_secs(2);
        let _other = timeout(limit, acquire(root, &"b".repeat(64))).await??;
        let upper = digest.to_uppercase();
        let waiting = acquire(root, &upper);
        assert!(timeout(Duration::from_millis(120), waiting).await.is_err());
        drop(first);
        timeout(limit, acquire(root, &digest)).await??;
        Ok(())
    }
}
