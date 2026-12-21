use crate::i18n::I18n;
use anyhow::{Context, Result};
use std::{
    cmp::Reverse,
    collections::{BTreeSet, BinaryHeap},
    fs::{self, File, TryLockError},
    io::ErrorKind,
    path::{Path, PathBuf},
    time::SystemTime,
};

pub async fn prune(
    dir: PathBuf,
    max_mib: u64,
    stop: crate::lifecycle::Shutdown,
    i18n: I18n,
) -> Result<()> {
    let signal = stop.clone();
    let report = tokio::task::spawn_blocking(move || {
        evict(&dir, max_mib.saturating_mul(1 << 20), i18n, || {
            stop.has_changed().unwrap_or(true)
        })
    })
    .await??;
    if !report.is_null() && !signal.has_changed().unwrap_or(true) {
        println!("{report}");
    }
    Ok(())
}

fn regular(path: &Path) -> Result<Option<fs::Metadata>> {
    match fs::symlink_metadata(path) {
        Ok(m) => Ok(m.is_file().then_some(m)),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.into()),
    }
}

// A recent write to any member keeps the entire download fresh.
fn snapshot(base: &Path) -> Result<(Option<SystemTime>, u64, Vec<PathBuf>)> {
    let (mut newest, mut size, mut files) = (None, 0, Vec::new());
    for ext in ["", "part", "resume"] {
        let path = base.with_extension(ext);
        if let Some(m) = regular(&path)? {
            newest = newest.max(Some(m.modified()?));
            size += m.len();
            files.push(path);
        }
    }
    Ok((newest, size, files))
}

fn evict(
    dir: &Path,
    limit: u64,
    i18n: I18n,
    cancelled: impl Fn() -> bool,
) -> Result<serde_json::Value> {
    let read_error = i18n.text("cli.cache_prune.error.read_directory");
    anyhow::ensure!(
        fs::symlink_metadata(dir).context(read_error)?.is_dir(),
        i18n.text("cli.cache_prune.error.expected_directory")
    );
    let mut groups = BTreeSet::new();
    for entry in fs::read_dir(dir).context(read_error)? {
        if cancelled() {
            return Ok(serde_json::Value::Null);
        }
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        let digest = name
            .strip_suffix(".part")
            .or_else(|| name.strip_suffix(".resume"))
            .unwrap_or(name);
        if digest.len() == 64
            && digest
                .bytes()
                .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
            && entry.file_type()?.is_file()
            && regular(&dir.join(digest).with_extension("lock"))?.is_some()
        {
            groups.insert(dir.join(digest));
        }
    }
    let mut queue = BinaryHeap::new();
    let (mut remaining_bytes, mut freed_bytes, mut skipped_locked) = (0u64, 0u64, 0u64);
    for base in groups {
        if cancelled() {
            return Ok(serde_json::Value::Null);
        }
        let (time, size, _) = snapshot(&base)?;
        remaining_bytes += size;
        queue.push(Reverse((time, base, size)));
    }
    while limit == 0 || remaining_bytes > limit {
        if cancelled() {
            return Ok(serde_json::Value::Null);
        }
        let Some(Reverse((time, base, size))) = queue.pop() else {
            break;
        };
        let path = base.with_extension("lock");
        // Only the downloader creates lock files. A digest-like filename alone
        // does not identify a BKMSD entry.
        if regular(&path)?.is_none() {
            continue;
        }
        let lock = File::options().read(true).write(true).open(path)?;
        match lock.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => {
                skipped_locked += 1;
                continue;
            }
            Err(TryLockError::Error(e)) => return Err(e.into()),
        }
        let (current, bytes, files) = snapshot(&base)?;
        remaining_bytes = remaining_bytes - size + bytes;
        if current != time {
            queue.push(Reverse((current, base, bytes)));
            continue;
        }
        if limit != 0 && remaining_bytes <= limit {
            break;
        }
        for file in files {
            fs::remove_file(file)?;
        }
        remaining_bytes -= bytes;
        freed_bytes += bytes;
    }
    Ok(
        serde_json::json!({ "freed_bytes": freed_bytes, "remaining_bytes": remaining_bytes, "skipped_locked": skipped_locked }),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zero_limit_removes_empty_files_unless_cancelled() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("a".repeat(64));
        let lock = path.with_extension("lock");
        File::create(&lock)?;
        File::create(&path)?;
        assert!(evict(dir.path(), 0, I18n::default(), || true)?.is_null());
        assert!(path.exists());
        evict(dir.path(), 0, I18n::default(), || false)?;
        assert!(!path.exists() && lock.exists());
        Ok(())
    }

    #[test]
    fn removes_oldest_group_first() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let old = dir.path().join("b".repeat(64));
        let new = dir.path().join("a".repeat(64));
        for path in [&old, &new] {
            File::create(path.with_extension("lock"))?;
            fs::write(path, "1234")?;
        }
        File::options()
            .write(true)
            .open(&old)?
            .set_modified(SystemTime::now() - std::time::Duration::from_secs(3600))?;
        assert_eq!(
            evict(dir.path(), 4, I18n::default(), || false)?["remaining_bytes"],
            4
        );
        assert!(!old.exists() && new.exists());
        Ok(())
    }

    #[test]
    fn skips_active_and_removes_partial_pair() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let active = dir.path().join("a".repeat(64));
        let partial = dir.path().join("b".repeat(64));
        let other = dir.path().join("c".repeat(64));
        File::create(partial.with_extension("lock"))?;
        let lock = File::create(active.with_extension("lock"))?;
        lock.try_lock()?;
        fs::write(&active, "busy")?;
        fs::write(partial.with_extension("part"), "abc")?;
        fs::write(partial.with_extension("resume"), "de")?;
        fs::write(&other, "keep")?;
        #[cfg(unix)]
        std::os::unix::fs::symlink(&other, &partial)?;
        assert_eq!(
            evict(dir.path(), 0, I18n::default(), || false)?,
            serde_json::json!({"freed_bytes":5,"remaining_bytes":4,"skipped_locked":1})
        );
        assert!(active.exists() && other.exists() && partial.with_extension("lock").exists());
        assert!(!partial.with_extension("part").exists());
        assert!(!partial.with_extension("resume").exists());
        #[cfg(unix)]
        assert!(partial.is_symlink());
        Ok(())
    }
}
