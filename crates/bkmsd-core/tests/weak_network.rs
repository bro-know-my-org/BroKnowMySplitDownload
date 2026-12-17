mod support;

use bkmsd_core::{Config, Engine, Stats};
use http::HeaderMap;
use http_body_util::BodyExt;
use std::{sync::atomic::Ordering::Relaxed, time::Duration};
use support::{Fault, Origin, content};
use tokio::time::timeout;

const LEN: usize = 256 * 1024;

async fn check(fault: Fault, expected: &[usize], succeeds: bool) {
    let origin = Origin::start(LEN, fault).await;
    let client = Engine::new(Config {
        adaptive: true,
        concurrency: 1,
        threshold: 1,
        segment_size: LEN,
        ..Default::default()
    })
    .unwrap();
    let stats = Stats::default();
    let transfer = async {
        let response = client
            .get_tracked(origin.url.parse().unwrap(), HeaderMap::new(), stats.clone())
            .await?;
        Ok::<_, anyhow::Error>(response.into_body().collect().await?.to_bytes())
    };
    let drive_timeout = async {
        if let Fault::StallOnce(prefix) = fault {
            while stats.upstream_bytes.load(Relaxed) < (prefix + 1) as u64 {
                tokio::task::yield_now().await;
            }
            // Keep TCP setup on real time. Only skip the idle body interval.
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(31)).await;
            tokio::time::resume();
        }
        std::future::pending::<()>().await;
    };
    let result = timeout(Duration::from_secs(40), async {
        tokio::select! {
            result = transfer => result,
            () = drive_timeout => unreachable!(),
        }
    })
    .await
    .expect("transfer stalled");
    if succeeds {
        assert_eq!(&result.unwrap()[..], content(LEN));
    } else {
        assert!(result.is_err());
    }

    let records = origin.records();
    origin.finish().await;
    assert_eq!(records.len(), 1 + expected.len(), "{records:?}");
    assert_eq!(records[0].range.as_deref(), Some("bytes=0-0"));
    assert_eq!(records[0].sent, 1);
    let mut start = 0;
    for (request, &sent) in records[1..].iter().zip(expected) {
        assert_eq!(request.range, Some(format!("bytes={start}-{}", LEN - 1)));
        assert_eq!(request.if_match.as_deref(), Some("\"v1\""));
        assert_eq!(request.sent, sent);
        start += sent;
    }
    assert_eq!(stats.requests.load(Relaxed), records.len() as u64);
    if matches!(fault, Fault::Unavailable { .. }) {
        if succeeds {
            assert!(records[2].at - records[1].at >= Duration::from_secs(2));
        }
        assert_eq!(
            stats.rate_limits.load(Relaxed),
            if succeeds { 1 } else { 3 }
        );
    }
    assert_eq!(stats.retries.load(Relaxed), expected.len() as u64 - 1);
    assert_eq!(stats.upstream_bytes.load(Relaxed), (start + 1) as u64);
}

#[tokio::test]
async fn seeded_cuts_resume_exact_tails() {
    let mut seed = 0x5eed_u32;
    let mut cut = || {
        seed = seed.wrapping_mul(1664525).wrapping_add(1013904223);
        1 + seed as usize % (LEN / 2 - 1)
    };
    for _ in 0..4 {
        let [a, b] = [cut(), cut()];
        check(Fault::Cuts([a, b]), &[a, b, LEN - a - b], true).await;
    }
}

#[tokio::test]
async fn persistent_short_reads_stop_after_three_attempts() {
    check(Fault::ShortAlways(8193), &[8193; 3], false).await;
}

#[tokio::test]
async fn transient_status_honors_retry_after() {
    for status in [429, 503] {
        let fault = Fault::Unavailable {
            status,
            persistent: false,
        };
        check(fault, &[0, LEN], true).await;
    }
}

#[tokio::test]
async fn persistent_rate_limit_stops_after_three_attempts() {
    let fault = Fault::Unavailable {
        status: 429,
        persistent: true,
    };
    check(fault, &[0; 3], false).await;
}

#[tokio::test]
async fn stalled_body_resumes_at_first_missing_byte() {
    check(Fault::StallOnce(65539), &[65539, LEN - 65539], true).await;
}
