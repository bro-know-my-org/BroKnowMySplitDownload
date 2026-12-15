use std::{
    path::{Path, PathBuf},
    time::Instant,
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

async fn fetch(engine: &Engine, mut url: Url) -> Result<Response<Body>> {
    for count in 0..=MAX_REDIRECTS {
        let mut headers = HeaderMap::new();
        headers.insert(header::ACCEPT_ENCODING, "identity".parse()?);
        let response = engine.get(url.as_str().parse()?, headers).await?;
        match response.status().as_u16() {
            301 | 302 | 303 | 307 | 308 => url = redirect(&url, response.headers(), count)?,
            _ => {
                ensure!(
                    response.status() == StatusCode::OK,
                    "expected HTTP 200, got {}",
                    response.status()
                );
                return Ok(response);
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
    mut writer: impl AsyncWrite + Unpin,
) -> Result<Transfer> {
    let start = Instant::now();
    let response = fetch(engine, url).await?;
    let stats = response.extensions().get::<Stats>().cloned();
    let length = response
        .headers()
        .get(header::CONTENT_LENGTH)
        .map(|v| v.to_str()?.parse::<u64>().context("invalid Content-Length"))
        .transpose()?;
    let mut body = response.into_body();
    let mut hasher = Sha256::new();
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
        writer.write_all(&data).await?;
        hasher.update(&data);
    }
    ensure!(length.is_none_or(|len| bytes == len), "incomplete body");
    writer.flush().await?;
    let elapsed = start.elapsed().as_secs_f64();
    let digest = format!("{:x}", hasher.finalize());
    let report = json!({
        "progressive": engine.config().progressive && stats.as_ref().is_some_and(|s| s.decision == "parallel"),
        "amplification": stats.as_ref().filter(|_| bytes > 0).map(|s| s.upstream_bytes.load(std::sync::atomic::Ordering::Relaxed) as f64 / bytes as f64),
        "bytes": bytes,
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
    let dir = output
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let (file, temp) = NamedTempFile::new_in(dir)?.into_parts();
    let writer = BufWriter::new(tokio::fs::File::from_std(file));
    let result = transfer(&engine, url, writer).await?;
    publish(temp, &output, sha256.as_deref(), &result.digest)?;
    println!("{}", result.report);
    Ok(())
}

pub async fn bench(config: Config, url: String, concurrency: Vec<usize>) -> Result<()> {
    let url = validate_url(Url::parse(&url)?)?;
    ensure!(
        !concurrency.is_empty() && !concurrency.contains(&0),
        "expected positive concurrency values"
    );
    let mut baseline = None;
    for count in concurrency {
        let mut run = config.clone();
        run.concurrency = count;
        let engine = Engine::new(run)?;
        let mut result = transfer(&engine, url.clone(), tokio::io::sink()).await?;
        ensure!(
            baseline.get_or_insert(result.digest.clone()) == &result.digest,
            "benchmark content changed"
        );
        result.report["concurrency"] = json!(count);
        println!("{}", result.report);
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
