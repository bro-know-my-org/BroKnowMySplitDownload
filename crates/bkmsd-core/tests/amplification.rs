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
        hash.update(&data);
        received += data.len();
        drop(data);
        match reader {
            Reader::Slow => sleep(Duration::from_millis(20)).await,
            Reader::Paused | Reader::Cancel if received == PART => {
                sleep(Duration::from_millis(250)).await;
                let sent: usize = origin.records().iter().map(|r| r.sent).sum();
                assert!(sent <= received + WINDOW + 1);
                if matches!(reader, Reader::Cancel) {
                    break;
                }
            }
            _ => {}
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

fn verify(origin: &Origin, reader: Reader, received: usize) {
    let records = origin.records();
    let source: usize = records.iter().map(|r| r.sent).sum();
    let (probe, ranges) = records.split_first().unwrap();
    assert_eq!(probe.range.as_deref(), Some("bytes=0-0"));
    assert_eq!(probe.sent, 1);
    let mut covered = [false; LEN / PART];
    for record in ranges {
        let index = (0..covered.len())
            .find(|i| {
                let start = i * PART;
                record.range.as_ref() == Some(&format!("bytes={start}-{}", start + PART - 1))
            })
            .expect("unexpected source range");
        assert!(!covered[index], "duplicate range {record:?}");
        covered[index] = true;
        assert!(record.sent <= PART);
        if index * PART < received {
            assert_eq!(record.sent, PART);
        }
    }
    assert!(covered[..received / PART].iter().all(|&seen| seen));
    let waste = source - received - probe.sent;
    eprintln!(
        "{reader:?}: received={received} source={source} requests={} waste={waste}",
        records.len()
    );
    if matches!(reader, Reader::Cancel) {
        assert!(waste <= WINDOW);
        assert!(ranges.len() <= received / PART + WIDTH);
        assert!(!covered[received / PART + WIDTH..].contains(&true));
    } else {
        assert_eq!(waste, 0);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "release stress test with three simultaneous readers"]
async fn delayed_end_amplification() {
    let engine = Engine::new(Config {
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
    verify(&cancel, Reader::Cancel, a);
    verify(&slow, Reader::Slow, b);
    verify(&paused, Reader::Paused, c);
}
