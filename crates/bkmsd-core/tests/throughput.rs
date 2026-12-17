mod support;

use bkmsd_core::{Config, Engine, Stats};
use http::{HeaderMap, StatusCode};
use http_body_util::BodyExt;
use sha2::{Digest, Sha256};
use std::sync::atomic::Ordering::Relaxed;
use std::time::{Duration, Instant};
use support::{Origin, Rate, content};

const MIB: usize = 1 << 20;
const RATE: usize = 8 * MIB;

#[tokio::test]
#[ignore = "controlled throughput measurement, run with --release --ignored --nocapture"]
async fn controlled_throughput() {
    for (len, segment_size, rate, widths) in [
        (
            16 * MIB,
            MIB,
            Rate::PerConnection(RATE),
            &[1, 2, 4, 8, 16][..],
        ),
        (16 * MIB, MIB, Rate::Aggregate(RATE), &[1, 2, 4, 8, 16][..]),
        (
            128 * MIB,
            2 * MIB,
            Rate::PerConnection(16 * MIB),
            &[4, 8][..],
        ),
    ] {
        let expected = Sha256::digest(content(len));
        let cases = std::iter::once((0, false, false)).chain(widths.iter().flat_map(|&n| {
            [(n, false, false), (n, true, false)]
                .into_iter()
                .chain(matches!(n, 4 | 8).then_some((n, false, true)))
        }));
        for (workers, progressive, adaptive) in cases {
            let origin = Origin::limited(len, rate).await;
            let engine = Engine::new(Config {
                accelerate: workers != 0,
                progressive,
                adaptive,
                concurrency: workers.max(1),
                threshold: 1,
                segment_size,
                window_size: 16 * MIB,
            })
            .unwrap();
            let uri = origin.url.parse().unwrap();
            let start = Instant::now();
            let (bytes, ttfb, stats) = tokio::time::timeout(Duration::from_secs(30), async {
                let response = engine.get(uri, HeaderMap::new()).await.unwrap();
                assert_eq!(response.status(), StatusCode::OK);
                let stats = response.extensions().get::<Stats>().unwrap().clone();
                let mut body = response.into_body();
                let mut bytes = Vec::with_capacity(len);
                let mut first = None;
                while let Some(frame) = body.frame().await {
                    if let Ok(data) = frame.unwrap().into_data()
                        && !data.is_empty()
                    {
                        first.get_or_insert_with(|| start.elapsed());
                        bytes.extend_from_slice(&data);
                    }
                }
                (bytes, first.expect("empty response"), stats)
            })
            .await
            .expect("transfer stalled");
            let seconds = start.elapsed().as_secs_f64();
            assert_eq!(bytes.len(), len);
            let digest = Sha256::digest(&bytes);
            assert_eq!(digest, expected);

            let records = origin.records();
            let wire = records.iter().map(|r| r.sent).sum::<usize>();
            assert_eq!(stats.upstream_bytes.load(Relaxed), wire as u64);
            let peak_width = stats.peak_width.load(Relaxed);
            let current_width = stats.current_width.load(Relaxed);
            let width_changes = stats.width_changes.load(Relaxed);
            if workers == 0 {
                assert_eq!((peak_width, current_width, width_changes), (0, 0, 0));
            } else {
                let limit = workers.min(16 * MIB / segment_size) as u64;
                assert!((1..=limit).contains(&peak_width));
                assert!((1..=peak_width).contains(&current_width));
                if progressive {
                    assert_eq!(peak_width, limit);
                    assert_eq!(width_changes > 0, limit > 2);
                } else if adaptive {
                    if width_changes == 0 {
                        assert_eq!(peak_width, limit.min(2));
                    }
                } else {
                    assert_eq!(
                        (peak_width, current_width, width_changes),
                        (limit, limit, 0)
                    );
                }
            }
            let peak = origin.peak_connections();
            assert!((1..=workers.clamp(1, 8)).contains(&peak));
            if workers > 1 && !progressive && !adaptive && matches!(rate, Rate::PerConnection(_)) {
                assert!(peak >= 2);
            }
            let mode = if workers == 0 {
                assert_eq!(records.len(), 1);
                assert_eq!(records[0].range, None);
                assert_eq!(wire, len);
                "plain".to_owned()
            } else {
                assert_eq!(wire, len + 1);
                assert_eq!(records[0].range.as_deref(), Some("bytes=0-0"));
                assert_eq!(records[0].sent, 1);
                let mut spans: Vec<_> = records[1..]
                    .iter()
                    .map(|record| {
                        let range = record
                            .range
                            .as_deref()
                            .unwrap()
                            .strip_prefix("bytes=")
                            .unwrap();
                        let (start, end) = range.split_once('-').unwrap();
                        let start = start.parse::<usize>().unwrap();
                        let end = end.parse::<usize>().unwrap();
                        assert!(start <= end && end < len);
                        assert_eq!(record.sent, end - start + 1);
                        (start, record.sent)
                    })
                    .collect();
                spans.sort_unstable();
                let mut next = 0;
                for &(start, size) in &spans {
                    assert_eq!(start, next, "gap or overlap");
                    next += size;
                }
                assert_eq!(next, len);
                if progressive {
                    let first = spans[0].1;
                    assert!(first <= 256 * 1024);
                    assert!(spans.iter().any(|&(_, size)| size > first));
                    format!("progressive-{workers}")
                } else {
                    assert!(spans.iter().all(|&(_, size)| size == segment_size));
                    let policy = if adaptive { "adaptive" } else { "fixed" };
                    format!("{policy}-{workers}")
                }
            };
            println!(
                "{rate:?} {mode} peak={peak} peak_width={peak_width} current_width={current_width} width_changes={width_changes} ttfb={ttfb:?} wall={seconds:.4}s {:.2} MiB/s delivered={} wire={wire} sha256={digest:x}",
                len as f64 / MIB as f64 / seconds,
                bytes.len()
            );
        }
    }
}
