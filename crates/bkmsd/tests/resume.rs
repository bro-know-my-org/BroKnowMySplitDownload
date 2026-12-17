#[path = "../../bkmsd-core/tests/support/mod.rs"]
mod support;

use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{fs, time::Duration};
use support::{Origin, Rate, content};
use tokio::{
    process::Command,
    time::{sleep, timeout},
};

const MIB: usize = 1024 * 1024;
const LEN: usize = 12 * MIB;
const SEGMENT: usize = 256 * 1024;

async fn download(cmd: &mut Command) -> Value {
    let output = timeout(Duration::from_secs(30), cmd.kill_on_drop(true).output())
        .await
        .expect("download timed out")
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

#[tokio::test]
async fn killed_download_resumes_missing_suffix_then_hits_cache() {
    let origin = Origin::limited(LEN, Rate::Aggregate(4 * MIB)).await;
    let digest = format!("{:x}", Sha256::digest(content(LEN)));
    let dir = tempfile::tempdir().unwrap();
    let cache = dir.path().join("cache");
    let part = cache.join(format!("{digest}.part"));
    let sidecar = cache.join(format!("{digest}.resume"));
    let out = dir.path().join("output");
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_bkmsd"));
    cmd.kill_on_drop(true)
        .args(["--threshold", "1", "--segment-size", "256KiB", "download"])
        .args([
            origin.url.as_str(),
            "--sha256",
            digest.as_str(),
            "--cache-dir",
        ])
        .arg(&cache)
        .args(["--resume", "-o"])
        .arg(&out);

    let mut child = cmd.spawn().unwrap();
    timeout(Duration::from_secs(15), async {
        loop {
            assert_eq!(child.try_wait().unwrap(), None, "download exited early");
            if part.metadata().is_ok_and(|m| m.len() >= (2 * MIB) as u64) && sidecar.exists() {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("no resumable prefix");
    child.kill().await.unwrap();

    let checkpoint: Value = serde_json::from_slice(&fs::read(&sidecar).unwrap()).unwrap();
    let report = download(&mut cmd).await;
    let resumed = report["resumed_bytes"].as_u64().unwrap() as usize;
    assert_eq!(checkpoint["bytes"], resumed);
    assert!((1..LEN).contains(&resumed));
    eprintln!(
        "resumed={resumed} remaining={} upstream={}",
        LEN - resumed,
        LEN - resumed + 1
    );
    assert_eq!(report["bytes"], LEN);
    assert_eq!(report["transferred_bytes"], LEN - resumed);
    assert_eq!(report["stats"]["upstream_bytes"], LEN - resumed + 1);
    assert!(
        (report["amplification"].as_f64().unwrap() - (LEN - resumed + 1) as f64 / LEN as f64).abs()
            < 1e-12
    );
    let verify = || {
        let bytes = fs::read(&out).unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(bytes)), digest);
    };
    verify();
    assert!(!part.try_exists().unwrap());
    assert!(!sidecar.try_exists().unwrap());

    let records = origin.records();
    let mut probes = records
        .iter()
        .enumerate()
        .filter(|(_, r)| r.range.as_deref() == Some("bytes=0-0"));
    assert_eq!(probes.next().unwrap().0, 0);
    let before = probes.next().unwrap().0;
    assert!(probes.next().is_none());
    let interrupted = records[..before].iter().map(|r| r.sent).sum::<usize>();
    let total = records.iter().map(|r| r.sent).sum::<usize>();
    eprintln!(
        "first_attempt={interrupted} combined={total} amplification={:.6}",
        total as f64 / LEN as f64
    );
    // Besides two probes, allow one checkpoint interval plus the four in-flight slices.
    assert!(total <= LEN + 2 + MIB + 4 * SEGMENT);
    let requests = &records[before..];
    assert_eq!(requests[0].range.as_deref(), Some("bytes=0-0"));
    let mut actual: Vec<_> = requests[1..]
        .iter()
        .map(|r| r.range.clone().unwrap())
        .collect();
    let mut expected: Vec<_> = (resumed..LEN)
        .step_by(SEGMENT)
        .map(|start| format!("bytes={start}-{}", (start + SEGMENT).min(LEN) - 1))
        .collect();
    actual.sort_unstable();
    expected.sort_unstable();
    assert_eq!(actual, expected);
    assert_eq!(
        requests.iter().map(|r| r.sent).sum::<usize>(),
        LEN - resumed + 1
    );

    fs::remove_file(&out).unwrap();
    let hit = download(&mut cmd).await;
    assert_eq!(hit["stats"]["decision"], "cache_hit");
    assert_eq!(origin.records().len(), records.len());
    verify();
}

#[tokio::test]
async fn stale_or_corrupt_prefix_is_not_spliced() {
    let origin = Origin::start(MIB, support::Fault::None).await;
    let data = content(MIB);
    let digest = format!("{:x}", Sha256::digest(&data));
    let dir = tempfile::tempdir().unwrap();
    let base = dir.path().join(&digest);
    let mut record = serde_json::json!({
        "resource":format!("{:x}",Sha256::digest(origin.url.as_bytes())),
        "etag": b"\"v1\"".to_vec(), "total": MIB, "bytes": SEGMENT,
        "hash":format!("{:x}",Sha256::digest(&data[..SEGMENT])),
    });
    for case in [
        "changed_etag",
        "damaged_bytes",
        "bad_metadata",
        "uncommitted_tail",
    ] {
        let before = origin.records().len();
        let out = dir.path().join(case);
        let mut prefix = data[..SEGMENT + 30].to_vec();
        prefix[SEGMENT..].fill(77);
        if case == "damaged_bytes" {
            prefix[0] ^= 1;
        }
        fs::write(base.with_extension("part"), prefix).unwrap();
        record["etag"] = serde_json::json!(if case == "changed_etag" {
            b"\"v2\""
        } else {
            b"\"v1\""
        });
        let meta = if case == "bad_metadata" {
            vec![b'{']
        } else {
            serde_json::to_vec(&record).unwrap()
        };
        fs::write(base.with_extension("resume"), meta).unwrap();
        let report = download(
            Command::new(env!("CARGO_BIN_EXE_bkmsd"))
                .args([
                    "--threshold",
                    "1",
                    "--segment-size",
                    "256KiB",
                    "download",
                    &origin.url,
                    "--sha256",
                    &digest,
                    "--cache-dir",
                ])
                .arg(dir.path())
                .args(["--resume", "-o"])
                .arg(&out),
        )
        .await;
        let offset = if case == "uncommitted_tail" {
            SEGMENT
        } else {
            0
        };
        assert_eq!(report["resumed_bytes"], offset, "{case}");
        assert_eq!(fs::read(out).unwrap(), data);
        let records = origin.records();
        let total = records[before..].iter().map(|r| r.sent).sum::<usize>();
        assert_eq!(total, MIB - offset + 1, "{case}");
        fs::remove_file(&base).unwrap();
    }
}
