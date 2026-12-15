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
        for workers in [0, 1, 2, 4, 8, 16] {
            let origin = Origin::limited(LEN, rate).await;
            let engine = Engine::new(Config {
                accelerate: workers != 0,
                concurrency: workers.max(1),
                threshold: 1,
                segment_size: MIB,
                window_size: LEN,
            })
            .unwrap();
            let uri = origin.url.parse().unwrap();
            let start = Instant::now();
            let body = tokio::time::timeout(Duration::from_secs(30), async {
                let response = engine.get(uri, HeaderMap::new()).await.unwrap();
                assert_eq!(response.status(), StatusCode::OK);
                response.into_body().collect().await.unwrap()
            })
            .await
            .expect("transfer stalled");
            let seconds = start.elapsed().as_secs_f64();
            let bytes = body.to_bytes();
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
                assert_eq!(records.len(), 1 + LEN / MIB);
                assert_eq!(records[0].range.as_deref(), Some("bytes=0-0"));
                assert_eq!(records[0].sent, 1);
                for start in (0..LEN).step_by(MIB) {
                    let range = format!("bytes={start}-{}", start + MIB - 1);
                    assert!(
                        records[1..]
                            .iter()
                            .any(|r| r.range.as_ref() == Some(&range) && r.sent == MIB),
                        "{range}"
                    );
                }
                format!("range-{workers}")
            };
            println!(
                "{rate:?} {mode} peak={peak} wall={seconds:.4}s {:.2} MiB/s wire={wire} sha256={digest:x}",
                LEN as f64 / MIB as f64 / seconds
            );
        }
    }
}
