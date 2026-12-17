//! cargo test --release -p bkmsd-core --test amplification -- --ignored --nocapture
mod support;

use bkmsd_core::{Config, Engine};
use http::{HeaderMap, StatusCode};
use http_body_util::BodyExt;
use sha2::{Digest, Sha256};
use std::time::Duration;
use support::{Fault, Origin, content};
use tokio::time::{sleep, timeout};

const PART: usize = 2 * 1024 * 1024;
const LEN: usize = 16 * PART;
const WIDTH: usize = 8;
const WINDOW: usize = WIDTH * PART;

#[derive(Clone, Copy, Debug)]
enum Reader {
    Slow,
    Paused,
    Cancel,
}

async fn consume(engine: &Engine, origin: &Origin, reader: Reader, expected: &[u8]) -> usize {
    let response = engine
        .get(origin.url.parse().unwrap(), HeaderMap::new())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let mut body = response.into_body();
    let mut hash = Sha256::new();
    let mut received = 0;
    while let Some(frame) = body.frame().await {
        let data = frame.unwrap().into_data().unwrap();
        let crosses_limit = received < PART && received + data.len() >= PART;
        let take = if crosses_limit {
            PART - received
        } else {
            data.len()
        };
        hash.update(&data[..take]);
        received += take;
        let suffix = (take < data.len()).then(|| data.slice(take..));
        drop(data);
        match reader {
            Reader::Slow => sleep(Duration::from_millis(20)).await,
            Reader::Paused | Reader::Cancel if crosses_limit => {
                sleep(Duration::from_millis(250)).await;
                let sent: usize = origin.records().iter().map(|r| r.sent).sum();
                assert!(sent <= received + WINDOW + 1);
                if matches!(reader, Reader::Cancel) {
                    // The entire frame came from the origin, but only its prefix was read.
                    break;
                }
            }
            _ => {}
        }
        if let Some(suffix) = suffix {
            hash.update(&suffix);
            received += suffix.len();
        }
    }
    drop(body);
    let target = if matches!(reader, Reader::Cancel) {
        PART
    } else {
        LEN
    };
    assert_eq!(received, target);
    assert_eq!(hash.finalize(), Sha256::digest(&expected[..target]));
    received
}

fn verify(origin: &Origin, reader: Reader, received: usize, progressive: bool) -> usize {
    let records = origin.records();
    let source: usize = records.iter().map(|r| r.sent).sum();
    let (probe, ranges) = records.split_first().unwrap();
    assert_eq!(probe.range.as_deref(), Some("bytes=0-0"));
    assert_eq!(probe.sent, 1);
    // Concurrent requests can arrive out of order. Check coverage in byte order.
    let mut spans: Vec<_> = ranges
        .iter()
        .map(|record| {
            let (start, end) = record
                .range
                .as_deref()
                .unwrap()
                .strip_prefix("bytes=")
                .unwrap()
                .split_once('-')
                .unwrap();
            (
                start.parse::<usize>().unwrap(),
                end.parse::<usize>().unwrap(),
                record.sent,
            )
        })
        .collect();
    spans.sort_unstable();
    let mut covered = 0;
    for (start, end, sent) in spans {
        // Only the fixed window can have several speculative requests in
        // flight at cancellation. Some may never arrive at the origin.
        if matches!(reader, Reader::Cancel) && !progressive && covered >= received {
            assert!(start >= covered && start.is_multiple_of(PART) && end < WINDOW);
        } else {
            assert_eq!(start, covered, "gap, overlap or replay at {start}");
        }
        if matches!(reader, Reader::Cancel) && progressive {
            assert!(end < 256 * 1024 + 2 * PART);
        }
        assert!(start <= end && end < LEN);
        let size = end - start + 1;
        if !progressive {
            assert_eq!(size, PART);
        } else if start == 0 {
            assert!(size <= 256 * 1024);
        }
        assert!(sent <= size);
        if start < received {
            assert_eq!(sent, size);
        }
        covered = end + 1;
    }
    assert!(covered >= received);
    let waste = source - received - probe.sent;
    eprintln!(
        "progressive={progressive} {reader:?}: received={received} source={source} requests={} waste={waste}",
        records.len()
    );
    if matches!(reader, Reader::Cancel) {
        if progressive {
            assert!(waste <= 8 * 1024 * 1024);
        } else {
            assert!(waste <= WINDOW);
            assert!(ranges.len() <= received / PART + WIDTH);
            assert!(covered <= received + WINDOW);
        }
    } else {
        assert_eq!(waste, 0);
    }
    waste
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "release stress test with three simultaneous readers"]
async fn delayed_end_amplification() {
    let fixed = run(false).await;
    let progressive = run(true).await;
    assert!(
        progressive < fixed,
        "progressive waste {progressive} >= fixed waste {fixed}"
    );
}

async fn run(progressive: bool) -> usize {
    let engine = Engine::new(Config {
        progressive,
        concurrency: WIDTH,
        segment_size: PART,
        threshold: 1,
        window_size: WINDOW,
        ..Default::default()
    })
    .unwrap();
    let expected = content(LEN);
    // Separate logs attribute every probe and payload byte to one reader.
    let fault = Fault::DelayedEnd(Duration::from_millis(100));
    let slow = Origin::start(LEN, fault).await;
    let paused = Origin::start(LEN, fault).await;
    let cancel = Origin::start(LEN, fault).await;
    let (a, b, c) = timeout(Duration::from_secs(90), async {
        tokio::join!(
            consume(&engine, &cancel, Reader::Cancel, &expected),
            consume(&engine, &slow, Reader::Slow, &expected),
            consume(&engine, &paused, Reader::Paused, &expected),
        )
    })
    .await
    .expect("readers stalled");
    verify(&slow, Reader::Slow, b, progressive);
    verify(&paused, Reader::Paused, c, progressive);
    verify(&cancel, Reader::Cancel, a, progressive)
}
