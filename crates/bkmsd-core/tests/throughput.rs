mod support;

use bkmsd_core::{Config, Engine};
use http::{HeaderMap, StatusCode};
use http_body_util::BodyExt;
use sha2::{Digest, Sha256};
use std::time::{Duration, Instant};
use support::{Origin, Rate, content};

const MIB: usize = 1 << 20;
const LEN: usize = 16 * MIB;
const RATE: usize = 8 * MIB;

#[tokio::test]
#[ignore = "controlled throughput measurement, run with --release --ignored --nocapture"]
async fn controlled_throughput() {
    let expected = Sha256::digest(content(LEN));
    for rate in [Rate::PerConnection(RATE), Rate::Aggregate(RATE)] {
        let cases = std::iter::once((0, false)).chain(
            [1, 2, 4, 8, 16]
                .into_iter()
                .flat_map(|n| [(n, false), (n, true)]),
        );
        for (workers, progressive) in cases {
            let origin = Origin::limited(LEN, rate).await;
            let engine = Engine::new(Config {
                accelerate: workers != 0,
                progressive,
                concurrency: workers.max(1),
                threshold: 1,
                segment_size: MIB,
                window_size: LEN,
            })
            .unwrap();
            let uri = origin.url.parse().unwrap();
            let start = Instant::now();
            let (bytes, ttfb) = tokio::time::timeout(Duration::from_secs(30), async {
                let response = engine.get(uri, HeaderMap::new()).await.unwrap();
                assert_eq!(response.status(), StatusCode::OK);
                let mut body = response.into_body();
                let mut bytes = Vec::with_capacity(LEN);
                let mut first = None;
                while let Some(frame) = body.frame().await {
                    if let Ok(data) = frame.unwrap().into_data()
                        && !data.is_empty()
                    {
                        first.get_or_insert_with(|| start.elapsed());
                        bytes.extend_from_slice(&data);
                    }
                }
                (bytes, first.expect("empty response"))
            })
            .await
            .expect("transfer stalled");
            let seconds = start.elapsed().as_secs_f64();
            assert_eq!(bytes.len(), LEN);
            let digest = Sha256::digest(&bytes);
            assert_eq!(digest, expected);

            let records = origin.records();
            let wire = records.iter().map(|r| r.sent).sum::<usize>();
            let peak = origin.peak_connections();
            assert!((1..=workers.clamp(1, 8)).contains(&peak));
            let mode = if workers == 0 {
                assert_eq!(records.len(), 1);
                assert_eq!(records[0].range, None);
                assert_eq!(wire, LEN);
                "plain".to_owned()
            } else {
                assert_eq!(wire, LEN + 1);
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
                        assert!(start <= end && end < LEN);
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
                assert_eq!(next, LEN);
                if progressive {
                    let first = spans[0].1;
                    assert!(first <= 256 * 1024);
                    assert!(spans.iter().any(|&(_, size)| size > first));
                    format!("progressive-{workers}")
                } else {
                    assert!(spans.iter().all(|&(_, size)| size == MIB));
                    format!("fixed-{workers}")
                }
            };
            println!(
                "{rate:?} {mode} peak={peak} ttfb={ttfb:?} wall={seconds:.4}s {:.2} MiB/s delivered={} wire={wire} sha256={digest:x}",
                LEN as f64 / MIB as f64 / seconds,
                bytes.len()
            );
        }
    }
}
