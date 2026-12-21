use crate::resume::Checkpoint;
use crate::{
    i18n::I18n,
    stats::{
        collector::Task,
        model::{Entry, ErrorKind, Method},
    },
    telemetry::Reporter,
};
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

fn validate_url(mut url: Url, i18n: I18n) -> Result<Url> {
    ensure!(
        matches!(url.scheme(), "http" | "https") && url.has_host(),
        i18n.text("cli.download.error.url_scheme")
    );
    ensure!(
        url.username().is_empty() && url.password().is_none(),
        i18n.text("cli.download.error.url_credentials")
    );
    url.set_fragment(None);
    Ok(url)
}

fn redirect(base: &Url, headers: &HeaderMap, count: usize, i18n: I18n) -> Result<Url> {
    ensure!(
        count < MAX_REDIRECTS,
        i18n.text("cli.download.error.redirect_limit")
    );
    let location = headers
        .get(header::LOCATION)
        .context(i18n.text("cli.download.error.redirect_location"))?;
    let next = validate_url(base.join(location.to_str()?)?, i18n)?;
    ensure!(
        base.scheme() != "https" || next.scheme() == "https",
        i18n.text("cli.download.error.redirect_downgrade")
    );
    Ok(next)
}

#[derive(Clone, Copy)]
pub struct Reporting {
    pub progress_secs: u64,
    pub timeout_secs: u64,
}

#[derive(Clone, Copy)]
struct TransferContext<'a> {
    reporting: Reporting,
    task: &'a Task,
    i18n: I18n,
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
    task: &Task,
    i18n: I18n,
) -> Result<(Url, Response<Body>)> {
    for count in 0..=MAX_REDIRECTS {
        let mut headers = HeaderMap::new();
        headers.insert(header::ACCEPT_ENCODING, "identity".parse()?);
        let stats = if count == 0 {
            task.stats()
        } else {
            Stats::default()
        };
        if count != 0 {
            task.set_stats(stats.clone(), true);
        }
        *monitor.stats.lock().unwrap() = stats.clone();
        let prefix = checkpoint.and_then(|s| s.prefix(&url));
        let requested = prefix.is_some();
        let response = engine
            .get_resuming(url.as_str().parse()?, headers, stats, prefix)
            .await
            .map_err(|error| upstream_failure(error, task))?;
        if let Some(stats) = response.extensions().get::<Stats>() {
            *monitor.stats.lock().unwrap() = stats.clone();
            task.set_stats(stats.clone(), false);
            task.set_method(if stats.decision == "parallel" {
                Method::Segmented
            } else {
                Method::Stream
            });
        }
        match response.status().as_u16() {
            301 | 302 | 303 | 307 | 308 => {
                url = redirect(&url, response.headers(), count, i18n).context(ErrorKind::Http)?
            }
            _ => {
                let accepted = response.status() == StatusCode::OK
                    || (requested
                        && response.status() == 206
                        && response
                            .extensions()
                            .get::<Stats>()
                            .is_some_and(|s| s.decision == "parallel"));
                if !accepted {
                    let status = response.status();
                    return Err(anyhow::anyhow!(
                        i18n.format("cli.download.error.http_status", &[("status", &status)],)
                    )
                    .context(ErrorKind::response(status).unwrap_or(ErrorKind::Http)));
                }
                return Ok((url, response));
            }
        }
    }
    unreachable!("redirect enforces the limit")
}

fn upstream_failure(error: anyhow::Error, task: &Task) -> anyhow::Error {
    let fallback = if task.has_segments() {
        ErrorKind::Segment
    } else {
        ErrorKind::Connection
    };
    let kind = ErrorKind::classify(&error, fallback);
    error.context(kind)
}

struct Transfer {
    digest: String,
    bytes: u64,
    report: Value,
}

async fn transfer(
    engine: &Engine,
    url: Url,
    writer: impl AsyncWrite + Unpin,
    checkpoint: Option<Checkpoint>,
    context: TransferContext<'_>,
    finish: impl AsyncFnOnce(&str, u64) -> Result<()>,
) -> Result<Value> {
    let TransferContext {
        reporting,
        task,
        i18n,
    } = context;
    let mut monitor = Monitor {
        config: engine.config(),
        start: Instant::now(),
        bytes: AtomicU64::default(),
        stats: Mutex::default(),
        active: true,
    };
    let result = {
        let task = stream(engine, url, writer, checkpoint, &monitor, task, i18n);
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
        return Err(TransferTimeout(i18n).into());
    };
    let result = async {
        let transfer = result?;
        finish(&transfer.digest, transfer.bytes).await?;
        Ok(transfer.report)
    }
    .await;
    monitor.active = false;
    result.inspect_err(|_| monitor.emit("failed"))
}

#[derive(Debug)]
pub(crate) struct TransferTimeout(I18n);

impl std::fmt::Display for TransferTimeout {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0.text("cli.download.error.timeout"))
    }
}

impl std::error::Error for TransferTimeout {}

async fn stream(
    engine: &Engine,
    url: Url,
    mut writer: impl AsyncWrite + Unpin,
    mut checkpoint: Option<Checkpoint>,
    monitor: &Monitor<'_>,
    task: &Task,
    i18n: I18n,
) -> Result<Transfer> {
    let start = monitor.start;
    let (url, response) = fetch(engine, url, monitor, checkpoint.as_ref(), task, i18n).await?;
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
        .map(|v| {
            v.to_str()?
                .parse::<u64>()
                .context(i18n.text("cli.download.error.content_length"))
        })
        .transpose()?;
    task.size(
        length.and_then(|length| length.checked_add(resumed)),
        resumed,
    );
    let mut body = response.into_body();
    let mut bytes = 0u64;
    let mut first_byte = None;
    while let Some(frame) = body.frame().await {
        let frame = match frame {
            Ok(frame) => frame,
            Err(error) => {
                let _ = writer.flush().await;
                return Err(upstream_failure(error, task));
            }
        };
        let Ok(data) = frame.into_data() else {
            continue;
        };
        if data.is_empty() {
            continue;
        }
        first_byte.get_or_insert_with(|| start.elapsed().as_secs_f64() * 1000.0);
        let chunk = data.len() as u64;
        bytes += chunk;
        ensure!(
            length.is_none_or(|len| bytes <= len),
            i18n.text("cli.download.error.body_too_long")
        );
        hasher.update(&data);
        if let Some(state) = checkpoint.take() {
            checkpoint = Some(state.append(data, resumed + bytes, hasher.clone()).await?);
            task.delivered(chunk, true);
        } else {
            writer.write_all(&data).await?;
        }
        monitor.bytes.store(bytes, Relaxed);
    }
    ensure!(
        length.is_none_or(|len| bytes == len),
        i18n.text("cli.download.error.body_incomplete")
    );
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
    Ok(Transfer {
        digest,
        bytes,
        report,
    })
}

fn default_output(url: &Url) -> PathBuf {
    url.path_segments()
        .and_then(|mut parts| parts.next_back())
        .filter(|name| !matches!(*name, "" | "." | "..") && !name.contains([':', '\\']))
        .unwrap_or("download.bin")
        .into()
}

fn publish(
    temp: TempPath,
    output: &Path,
    expected: Option<&str>,
    digest: &str,
    i18n: I18n,
) -> Result<()> {
    ensure!(
        expected.is_none_or(|hash| hash.eq_ignore_ascii_case(digest)),
        i18n.format("cli.download.error.sha256_mismatch", &[("digest", &digest)])
    );
    temp.persist_noclobber(output).with_context(|| {
        i18n.format("cli.download.error.publish", &[("path", &output.display())])
    })?;
    Ok(())
}

pub struct Options {
    pub url: String,
    pub output: Option<PathBuf>,
    pub sha256: Option<String>,
    pub cache_dir: Option<PathBuf>,
    pub resume: bool,
}

pub async fn download(
    engine: Engine,
    options: Options,
    reporting: Reporting,
    reporter: &Reporter,
    i18n: I18n,
) -> Result<()> {
    let url = match Url::parse(&options.url)
        .context(i18n.text("cli.download.error.invalid_url"))
        .and_then(|url| validate_url(url, i18n))
    {
        Ok(url) => url,
        Err(error) => {
            reporter
                .task(Entry::Download, None, None, true)
                .finish(Some(ErrorKind::InvalidRequest));
            return Err(error);
        }
    };
    let output = options
        .output
        .clone()
        .unwrap_or_else(|| default_output(&url));
    let mut task = reporter.task(
        Entry::Download,
        url.host_str(),
        output.file_name().and_then(|name| name.to_str()),
        true,
    );
    let context = TransferContext {
        reporting,
        task: &task,
        i18n,
    };
    let result = save(engine, options, url, output, reporter, context).await;
    task.finish(result.as_ref().err().map(|error| {
        if error.is::<TransferTimeout>() {
            ErrorKind::Timeout
        } else {
            ErrorKind::classify(error, ErrorKind::Io)
        }
    }));
    result
}

async fn save(
    engine: Engine,
    options: Options,
    url: Url,
    output: PathBuf,
    reporter: &Reporter,
    context: TransferContext<'_>,
) -> Result<()> {
    let TransferContext { task, i18n, .. } = context;
    let Options {
        sha256,
        cache_dir,
        resume,
        ..
    } = options;
    if let Some(hash) = &sha256 {
        ensure!(
            hash.len() == 64 && hash.bytes().all(|b| b.is_ascii_hexdigit()),
            anyhow::anyhow!(i18n.text("cli.download.error.sha256_format"))
                .context(ErrorKind::InvalidRequest)
        );
    }
    ensure!(
        !output.try_exists()?,
        i18n.text("cli.download.error.output_exists")
    );
    let cache = if let Some(dir) = cache_dir {
        let start = Instant::now();
        let digest = sha256
            .as_deref()
            .context(i18n.text("cli.download.error.cache_sha256"))?;
        let entry = crate::cache::acquire(&dir, digest)
            .await
            .context(i18n.text("cli.download.error.cache_open"))?;
        if let Some(bytes) = entry.restore(&output).await? {
            task.set_method(Method::Cache);
            task.size(Some(bytes), 0);
            task.delivered(bytes, true);
            if let Some(counts) = &reporter.0 {
                counts.cache_hit_bytes.fetch_add(bytes, Relaxed);
            }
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
                context,
                async |actual, bytes| {
                    crate::resume::finish(&entry, digest, actual)
                        .context(i18n.text("cli.download.error.resume_finish"))?;
                    if let Some(counts) = &reporter.0 {
                        counts.cache_write_bytes.fetch_add(bytes, Relaxed);
                    }
                    ensure!(
                        entry.restore(&output).await?.is_some(),
                        i18n.text("cli.download.error.cache_verify")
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
    let writer = BufWriter::new(crate::stats::tunnel::FileMeter {
        stream: tokio::fs::File::from_std(file),
        task,
        pending: 0,
    });
    let mut report = transfer(&engine, url, writer, None, context, async |digest, _| {
        publish(temp, &output, sha256.as_deref(), digest, i18n)
    })
    .await?;
    if let Some(entry) = cache {
        report["cache"] = match entry.store(&output).await {
            Ok(()) => {
                if let (Some(counts), Some(bytes)) = (&reporter.0, report["bytes"].as_u64()) {
                    counts.cache_write_bytes.fetch_add(bytes, Relaxed);
                }
                json!("stored")
            }
            Err(_) => {
                eprintln!("{}", i18n.text("cli.download.warning.cache_write"));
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
    i18n: I18n,
) -> Result<()> {
    let url = validate_url(
        Url::parse(&url).context(i18n.text("cli.download.error.invalid_url"))?,
        i18n,
    )?;
    ensure!(
        !concurrency.is_empty() && concurrency.iter().all(|n| (1..=32).contains(n)),
        i18n.text("cli.bench.error.concurrency")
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
            TransferContext {
                reporting,
                task: &Task::default(),
                i18n,
            },
            async |digest, _| {
                ensure!(
                    baseline.get_or_insert_with(|| digest.to_owned()) == digest,
                    i18n.text("cli.bench.error.content_changed")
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
        let i18n = I18n::default();
        let base = Url::parse("https://example.org/a/b").unwrap();
        let mut headers = HeaderMap::new();
        assert!(redirect(&base, &headers, 0, i18n).is_err());
        headers.insert(header::LOCATION, "../file?q=1#fragment".parse().unwrap());
        let next = redirect(&base, &headers, MAX_REDIRECTS - 1, i18n).unwrap();
        assert_eq!(next.as_str(), "https://example.org/file?q=1");
        assert_eq!(default_output(&next), Path::new("file"));
        assert!(redirect(&base, &headers, MAX_REDIRECTS, i18n).is_err());
        for location in ["http://example.org", "file:///tmp/a", "//user@example.org"] {
            headers.insert(header::LOCATION, location.parse().unwrap());
            assert!(redirect(&base, &headers, 0, i18n).is_err());
        }
    }

    #[test]
    fn publish_verifies_before_creating_and_never_overwrites() {
        let i18n = I18n::default();
        let dir = tempfile::tempdir().unwrap();
        let output = dir.path().join("out");
        let make_temp = || {
            let temp = NamedTempFile::new_in(dir.path()).unwrap();
            std::fs::write(temp.path(), b"new").unwrap();
            temp.into_temp_path()
        };
        assert!(publish(make_temp(), &output, Some("ab"), "cd", i18n).is_err());
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
        publish(make_temp(), &output, Some("AB"), "ab", i18n).unwrap();
        assert_eq!(std::fs::read(&output).unwrap(), b"new");
        std::fs::write(&output, b"existing").unwrap();
        assert!(publish(make_temp(), &output, None, "ab", i18n).is_err());
        assert_eq!(std::fs::read(output).unwrap(), b"existing");
    }
}
