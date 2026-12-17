use crate::resume::Checkpoint;
use std::{
    path::{Path, PathBuf},
    sync::{
        Mutex,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use bkmsd_core::{Body, Config, Engine, Stats};
use http::{HeaderMap, Response, StatusCode, header};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tempfile::{NamedTempFile, TempPath};
use tokio::io::{AsyncWrite, AsyncWriteExt, BufWriter};
use url::Url;

const MAX_REDIRECTS: usize = 10;

fn validate_url(mut url: Url) -> Result<Url> {
    ensure!(
        matches!(url.scheme(), "http" | "https") && url.has_host(),
        "expected HTTP(S) URL"
    );
    ensure!(
        url.username().is_empty() && url.password().is_none(),
        "URL credentials are unsupported"
    );
    url.set_fragment(None);
    Ok(url)
}

fn redirect(base: &Url, headers: &HeaderMap, count: usize) -> Result<Url> {
    ensure!(count < MAX_REDIRECTS, "too many redirects");
    let location = headers
        .get(header::LOCATION)
        .context("redirect missing Location")?;
    let next = validate_url(base.join(location.to_str()?)?)?;
    ensure!(
        base.scheme() != "https" || next.scheme() == "https",
        "refusing HTTPS downgrade"
    );
    Ok(next)
}

#[derive(Clone, Copy)]
pub struct Reporting {
    pub progress_secs: u64,
    pub timeout_secs: u64,
}

struct Monitor<'a> {
    config: &'a Config,
    start: Instant,
    bytes: AtomicU64,
    stats: Mutex<Stats>,
    active: bool,
}

impl Monitor<'_> {
    fn emit(&self, event: &str) {
        let mut stats = self.stats.lock().unwrap().clone();
        if stats.decision.is_empty() {
            stats.decision = if stats.current_width.load(Relaxed) > 0 {
                "parallel"
            } else {
                "pending"
            };
        }
        let report = json!({
            "event": event,
            "elapsed_ms": self.start.elapsed().as_secs_f64() * 1000.0,
            "bytes": self.bytes.load(Relaxed),
            "upstream_bytes": stats.upstream_bytes.load(Relaxed),
            "retries": stats.retries.load(Relaxed),
            "concurrency": self.config.concurrency,
            "progressive": self.config.progressive && stats.decision == "parallel",
            "adaptive": self.config.adaptive && stats.decision == "parallel",
            "stats": stats,
        });
        // Cancellation can run during unwinding or with a closed stderr.
        let _ =
            std::io::Write::write_fmt(&mut std::io::stderr().lock(), format_args!("{report}\n"));
    }
}

impl Drop for Monitor<'_> {
    fn drop(&mut self) {
        if self.active {
            self.emit("cancelled");
        }
    }
}

async fn fetch(
    engine: &Engine,
    mut url: Url,
    monitor: &Monitor<'_>,
    checkpoint: Option<&Checkpoint>,
) -> Result<(Url, Response<Body>)> {
    for count in 0..=MAX_REDIRECTS {
        let mut headers = HeaderMap::new();
        headers.insert(header::ACCEPT_ENCODING, "identity".parse()?);
        let stats = Stats::default();
        *monitor.stats.lock().unwrap() = stats.clone();
        let prefix = checkpoint.and_then(|s| s.prefix(&url));
        let requested = prefix.is_some();
        let response = engine
            .get_resuming(url.as_str().parse()?, headers, stats, prefix)
            .await?;
        if let Some(stats) = response.extensions().get::<Stats>() {
            *monitor.stats.lock().unwrap() = stats.clone();
        }
        match response.status().as_u16() {
            301 | 302 | 303 | 307 | 308 => url = redirect(&url, response.headers(), count)?,
            _ => {
                ensure!(
                    response.status() == StatusCode::OK
                        || (requested
                            && response.status() == 206
                            && response
                                .extensions()
                                .get::<Stats>()
                                .is_some_and(|s| s.decision == "parallel")),
                    "expected HTTP 200, got {}",
                    response.status()
                );
                return Ok((url, response));
            }
        }
    }
    unreachable!("redirect enforces the limit")
}

struct Transfer {
    digest: String,
    report: Value,
}

async fn transfer(
    engine: &Engine,
    url: Url,
    writer: impl AsyncWrite + Unpin,
    checkpoint: Option<Checkpoint>,
    reporting: Reporting,
    finish: impl AsyncFnOnce(&str) -> Result<()>,
) -> Result<Value> {
    let mut monitor = Monitor {
        config: engine.config(),
        start: Instant::now(),
        bytes: AtomicU64::default(),
        stats: Mutex::default(),
        active: true,
    };
    let result = {
        let task = stream(engine, url, writer, checkpoint, &monitor);
        let deadline = tokio::time::sleep(Duration::from_secs(reporting.timeout_secs));
        tokio::pin!(task, deadline);
        loop {
            tokio::select! {
                biased;
                _ = &mut deadline, if reporting.timeout_secs != 0 => break None,
                result = &mut task => break Some(result),
                _ = tokio::time::sleep(Duration::from_secs(reporting.progress_secs)),
                    if reporting.progress_secs != 0 => monitor.emit("progress"),
            }
        }
    };
    let Some(result) = result else {
        monitor.active = false;
        monitor.emit("timeout");
        anyhow::bail!("transfer timed out");
    };
    let result = async {
        let transfer = result?;
        finish(&transfer.digest).await?;
        Ok(transfer.report)
    }
    .await;
    monitor.active = false;
    result.inspect_err(|_| monitor.emit("failed"))
}

async fn stream(
    engine: &Engine,
    url: Url,
    mut writer: impl AsyncWrite + Unpin,
    mut checkpoint: Option<Checkpoint>,
    monitor: &Monitor<'_>,
) -> Result<Transfer> {
    let start = monitor.start;
    let (url, response) = fetch(engine, url, monitor, checkpoint.as_ref()).await?;
    let (resumed, mut hasher) = match checkpoint.take() {
        Some(state) => {
            let (state, bytes, hash) = state.begin(&url, &response).await?;
            checkpoint = Some(state);
            (bytes, hash)
        }
        None => (0, Sha256::new()),
    };
    let stats = response.extensions().get::<Stats>().cloned();
    let length = response
        .headers()
        .get(header::CONTENT_LENGTH)
        .map(|v| v.to_str()?.parse::<u64>().context("invalid Content-Length"))
        .transpose()?;
    let mut body = response.into_body();
    let mut bytes = 0u64;
    let mut first_byte = None;
    while let Some(frame) = body.frame().await {
        let Ok(data) = frame?.into_data() else {
            continue;
        };
        if data.is_empty() {
            continue;
        }
        first_byte.get_or_insert_with(|| start.elapsed().as_secs_f64() * 1000.0);
        bytes += data.len() as u64;
        ensure!(
            length.is_none_or(|len| bytes <= len),
            "body exceeds Content-Length"
        );
        hasher.update(&data);
        if let Some(state) = checkpoint.take() {
            checkpoint = Some(state.append(data, resumed + bytes, hasher.clone()).await?);
        } else {
            writer.write_all(&data).await?;
        }
        monitor.bytes.store(bytes, Relaxed);
    }
    ensure!(length.is_none_or(|len| bytes == len), "incomplete body");
    writer.flush().await?;
    let elapsed = start.elapsed().as_secs_f64();
    let digest = format!("{:x}", hasher.finalize());
    let report = json!({
        "adaptive": engine.config().adaptive && stats.as_ref().is_some_and(|s| s.decision == "parallel"),
        "progressive": engine.config().progressive && stats.as_ref().is_some_and(|s| s.decision == "parallel"),
        "amplification": stats.as_ref().filter(|_| bytes + resumed > 0).map(|s| s.upstream_bytes.load(Relaxed) as f64 / (bytes + resumed) as f64),
        "bytes": resumed + bytes,
        "resumed_bytes": resumed,
        "transferred_bytes": bytes,
        "sha256": digest,
        "elapsed_ms": elapsed * 1000.0,
        "first_byte_ms": first_byte,
        "bytes_per_second": bytes as f64 / elapsed.max(f64::EPSILON),
        "stats": stats,
    });
    Ok(Transfer { digest, report })
}

fn default_output(url: &Url) -> PathBuf {
    url.path_segments()
        .and_then(|mut parts| parts.next_back())
        .filter(|name| !matches!(*name, "" | "." | "..") && !name.contains([':', '\\']))
        .unwrap_or("download.bin")
        .into()
}

fn publish(temp: TempPath, output: &Path, expected: Option<&str>, digest: &str) -> Result<()> {
    ensure!(
        expected.is_none_or(|hash| hash.eq_ignore_ascii_case(digest)),
        "SHA-256 mismatch, got {digest}"
    );
    temp.persist_noclobber(output)
        .with_context(|| format!("cannot publish {}", output.display()))?;
    Ok(())
}

pub async fn download(
    engine: Engine,
    url: String,
    output: Option<PathBuf>,
    sha256: Option<String>,
    cache_dir: Option<PathBuf>,
    resume: bool,
    reporting: Reporting,
) -> Result<()> {
    let url = validate_url(Url::parse(&url)?)?;
    if let Some(hash) = &sha256 {
        ensure!(
            hash.len() == 64 && hash.bytes().all(|b| b.is_ascii_hexdigit()),
            "expected 64 hexadecimal SHA-256 digits"
        );
    }
    let output = output.unwrap_or_else(|| default_output(&url));
    ensure!(!output.try_exists()?, "output already exists");
    let cache = if let Some(dir) = cache_dir {
        let start = Instant::now();
        let digest = sha256.as_deref().context("cache requires --sha256")?;
        let entry = crate::cache::acquire(&dir, digest).await?;
        if let Some(bytes) = entry.restore(&output).await? {
            let result = json!({
                "cache": "hit", "bytes": bytes, "sha256": digest.to_ascii_lowercase(),
                "elapsed_ms": start.elapsed().as_secs_f64()*1000.0,
                "amplification": (bytes > 0).then_some(0.0),
                "stats": {"decision":"cache_hit","upstream_bytes":0,"requests":0,"retries":0}
            });
            println!("{result}");
            return Ok(());
        }
        if resume {
            let checkpoint = Checkpoint::load(&entry).await?;
            let mut report = transfer(
                &engine,
                url,
                tokio::io::sink(),
                Some(checkpoint),
                reporting,
                async |actual| {
                    crate::resume::finish(&entry, digest, actual)?;
                    ensure!(
                        entry.restore(&output).await?.is_some(),
                        "cached file failed verification"
                    );
                    Ok(())
                },
            )
            .await?;
            report["cache"] = json!("stored");
            println!("{report}");
            return Ok(());
        }
        Some(entry)
    } else {
        None
    };
    let dir = output
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let (file, temp) = NamedTempFile::new_in(dir)?.into_parts();
    let writer = BufWriter::new(tokio::fs::File::from_std(file));
    let mut report = transfer(&engine, url, writer, None, reporting, async |digest| {
        publish(temp, &output, sha256.as_deref(), digest)
    })
    .await?;
    if let Some(entry) = cache {
        report["cache"] = match entry.store(&output).await {
            Ok(()) => json!("stored"),
            Err(_) => {
                eprintln!("Warning: verified output saved, cache write failed");
                json!("store_failed")
            }
        };
    }
    println!("{report}");
    Ok(())
}

pub async fn bench(
    config: Config,
    url: String,
    concurrency: Vec<usize>,
    reporting: Reporting,
) -> Result<()> {
    let url = validate_url(Url::parse(&url)?)?;
    ensure!(
        !concurrency.is_empty() && concurrency.iter().all(|n| (1..=32).contains(n)),
        "expected concurrency values in 1..=32"
    );
    let mut baseline = None;
    for count in concurrency {
        let mut run = config.clone();
        run.concurrency = count;
        let engine = Engine::new(run)?;
        let mut report = transfer(
            &engine,
            url.clone(),
            tokio::io::sink(),
            None,
            reporting,
            async |digest| {
                ensure!(
                    baseline.get_or_insert_with(|| digest.to_owned()) == digest,
                    "benchmark content changed"
                );
                Ok(())
            },
        )
        .await?;
        report["concurrency"] = json!(count);
        println!("{report}");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn relative_redirects_are_bounded_and_strip_fragments() {
        let base = Url::parse("https://example.org/a/b").unwrap();
        let mut headers = HeaderMap::new();
        assert!(redirect(&base, &headers, 0).is_err());
        headers.insert(header::LOCATION, "../file?q=1#fragment".parse().unwrap());
        let next = redirect(&base, &headers, MAX_REDIRECTS - 1).unwrap();
        assert_eq!(next.as_str(), "https://example.org/file?q=1");
        assert_eq!(default_output(&next), Path::new("file"));
        assert!(redirect(&base, &headers, MAX_REDIRECTS).is_err());
        for location in ["http://example.org", "file:///tmp/a", "//user@example.org"] {
            headers.insert(header::LOCATION, location.parse().unwrap());
            assert!(redirect(&base, &headers, 0).is_err());
        }
    }

    #[test]
    fn publish_verifies_before_creating_and_never_overwrites() {
        let dir = tempfile::tempdir().unwrap();
        let output = dir.path().join("out");
        let make_temp = || {
            let temp = NamedTempFile::new_in(dir.path()).unwrap();
            std::fs::write(temp.path(), b"new").unwrap();
            temp.into_temp_path()
        };
        assert!(publish(make_temp(), &output, Some("ab"), "cd").is_err());
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
        publish(make_temp(), &output, Some("AB"), "ab").unwrap();
        assert_eq!(std::fs::read(&output).unwrap(), b"new");
        std::fs::write(&output, b"existing").unwrap();
        assert!(publish(make_temp(), &output, None, "ab").is_err());
        assert_eq!(std::fs::read(output).unwrap(), b"existing");
    }
}
