mod support;

use bkmsd_core::{Config, Engine, Stats};
use http::{HeaderMap, StatusCode, header::RANGE};
use http_body_util::BodyExt;
use sha2::{Digest, Sha256};
use std::{sync::atomic::Ordering::Relaxed, time::Duration};
use support::{Fault, Origin, content};
use tokio::time::{sleep, timeout};

const SEG: usize = 256 * 1024;
const LIMIT: Duration = Duration::from_secs(15);

fn engine(segment_size: usize, concurrency: usize, slots: usize) -> Engine {
    Engine::new(Config {
        concurrency,
        segment_size,
        threshold: 1,
        window_size: slots * segment_size,
        ..Default::default()
    })
    .unwrap()
}

async fn full(client: &Engine, origin: &Origin) -> bytes::Bytes {
    timeout(LIMIT, async {
        let response = client
            .get(origin.url.parse().unwrap(), HeaderMap::new())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        response.into_body().collect().await.unwrap().to_bytes()
    })
    .await
    .expect("transfer stalled")
}

#[tokio::test]
async fn delayed_end_does_not_replay_completed_payloads() {
    const PART: usize = 2 * 1024 * 1024;
    const LEN: usize = 16 * PART;
    let client = engine(PART, 8, 8);
    let expected = Sha256::digest(content(LEN));
    for delay in [
        Duration::ZERO,
        Duration::from_millis(100),
        Duration::from_secs(1),
    ] {
        let origin = Origin::start(LEN, Fault::DelayedEnd(delay)).await;
        let body = full(&client, &origin).await;
        assert_eq!(Sha256::digest(&body), expected);
        let records = origin.records();
        assert_eq!(records.len(), 17, "delay {delay:?}: {records:?}");
        assert_eq!(records[0].range.as_deref(), Some("bytes=0-0"));
        assert_eq!(records[0].sent, 1);
        for request in &records {
            assert_eq!(request.accept_encoding.as_deref(), Some("identity"));
        }
        for start in (0..LEN).step_by(PART) {
            let range = format!("bytes={start}-{}", start + PART - 1);
            let request = records[1..]
                .iter()
                .find(|r| r.range.as_ref() == Some(&range))
                .unwrap();
            assert_eq!(request.if_match.as_deref(), Some("\"v1\""));
            assert_eq!(request.sent, PART);
        }
    }
}

#[tokio::test]
async fn short_read_resumes_at_first_missing_byte() {
    let len = 2 * SEG + 17;
    let prefix = 65539;
    let origin = Origin::start(len, Fault::ShortOnce(prefix)).await;
    let body = full(&engine(SEG, 1, 1), &origin).await;
    assert_eq!(&body[..], content(len));
    let records = origin.records();
    assert_eq!(records.len(), 5);
    assert_eq!(records[1].range, Some(format!("bytes=0-{}", SEG - 1)));
    assert_eq!(records[1].sent, prefix);
    assert_eq!(
        records[2].range,
        Some(format!("bytes={prefix}-{}", SEG - 1))
    );
    assert_eq!(records[2].if_match.as_deref(), Some("\"v1\""));
    assert_eq!(records.iter().map(|r| r.sent).sum::<usize>(), len + 1);
}

#[tokio::test]
async fn rejects_changed_validator_and_misaligned_range() {
    for fault in [Fault::ChangeEtag, Fault::BadRange] {
        let origin = Origin::start(3 * SEG, fault).await;
        let client = engine(SEG, 2, 2);
        timeout(LIMIT, async {
            let err = client
                .get(origin.url.parse().unwrap(), HeaderMap::new())
                .await
                .expect_err("invalid first segment returned headers");
            assert_eq!(
                err.to_string(),
                "invalid segment metadata or changed representation"
            );
        })
        .await
        .unwrap();
        let records = origin.records();
        assert!(records.len() >= 2);
        assert_eq!(records[0].range.as_deref(), Some("bytes=0-0"));
    }
}

#[tokio::test]
async fn ignored_probe_reuses_the_200_body() {
    let len = 3 * SEG + 1;
    let origin = Origin::start(len, Fault::IgnoreRange).await;
    assert_eq!(&full(&engine(SEG, 2, 2), &origin).await[..], content(len));
    let records = origin.records();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].range.as_deref(), Some("bytes=0-0"));
    assert_eq!(records[0].sent, len);
}

#[tokio::test]
async fn slow_head_keeps_output_ordered() {
    let len = 5 * SEG + 7;
    let origin = Origin::start(len, Fault::HoldHead).await;
    let client = engine(SEG, 3, 3);
    let observe = async {
        origin.gate.ready.notified().await;
        loop {
            let records = origin.records();
            if records.iter().any(|r| r.sent == SEG) {
                origin.gate.release.notify_one();
                assert!(records.len() <= 4);
                break;
            }
            sleep(Duration::from_millis(5)).await;
        }
    };
    let (body, observed) = tokio::join!(full(&client, &origin), timeout(LIMIT, observe));
    observed.unwrap();
    assert_eq!(&body[..], content(len));
}

#[tokio::test]
async fn paused_reader_bounds_prefetch() {
    let client = engine(SEG, 2, 2);
    let origin = Origin::start(32 * SEG, Fault::None).await;
    timeout(LIMIT, async {
        let response = client
            .get(origin.url.parse().unwrap(), HeaderMap::new())
            .await
            .unwrap();
        let stats = response.extensions().get::<Stats>().unwrap().clone();
        let mut body = response.into_body();
        body.frame().await.unwrap().unwrap();
        while stats.upstream_bytes.load(Relaxed) < (2 * SEG + 1) as u64 {
            sleep(Duration::from_millis(5)).await;
        }
        sleep(Duration::from_millis(50)).await;
        assert_eq!(stats.requests.load(Relaxed), 3);
        assert_eq!(stats.upstream_bytes.load(Relaxed), (2 * SEG + 1) as u64);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn drop_stops_requests() {
    let client = engine(SEG, 2, 2);
    let origin = Origin::start(32 * SEG, Fault::HoldSecond).await;
    let response = timeout(
        LIMIT,
        client.get(origin.url.parse().unwrap(), HeaderMap::new()),
    )
    .await
    .unwrap()
    .unwrap();
    let stats = response.extensions().get::<Stats>().unwrap().clone();
    let mut body = response.into_body();
    let first = timeout(LIMIT, body.frame())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_data()
        .unwrap();
    assert!(!first.is_empty());
    timeout(LIMIT, origin.gate.ready.notified()).await.unwrap();
    assert_eq!(stats.requests.load(Relaxed), 3);
    drop(body);
    drop(first);
    timeout(LIMIT, origin.gate.release.notified())
        .await
        .unwrap();
    assert_eq!(stats.requests.load(Relaxed), 3);
    origin.finish().await;
    let next = Origin::start(3 * SEG, Fault::None).await;
    assert_eq!(&full(&client, &next).await[..], content(3 * SEG));
}

#[tokio::test]
async fn single_range_preserves_bounds_and_partial_tail() {
    let len = 4 * SEG + 17;
    let origin = Origin::start(len, Fault::None).await;
    let client = engine(SEG, 2, 2);
    let start = 37;
    let end = 3 * SEG + 11;
    let mut headers = HeaderMap::new();
    headers.insert(RANGE, format!("bytes={start}-{end}").parse().unwrap());
    timeout(LIMIT, async {
        let response = client
            .get(origin.url.parse().unwrap(), headers)
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(
            response.headers()["content-range"],
            format!("bytes {start}-{end}/{len}")
        );
        assert_eq!(
            response.headers()["content-length"],
            (end - start + 1).to_string()
        );
        let body = response.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(&body[..], &content(len)[start..=end]);
    })
    .await
    .unwrap();
    let records = origin.records();
    assert_eq!(records[0].range.as_deref(), Some("bytes=0-0"));
    assert_eq!(
        records[1..].iter().map(|r| r.sent).sum::<usize>(),
        end - start + 1
    );
}

#[tokio::test]
async fn empty_and_single_byte_objects() {
    let client = engine(SEG, 2, 2);
    for len in [0, 1] {
        let origin = Origin::start(len, Fault::None).await;
        assert_eq!(&full(&client, &origin).await[..], content(len));
    }
}

#[tokio::test]
async fn framing_timeout_does_not_replay_a_full_segment() {
    let origin = Origin::start(SEG, Fault::DelayedEnd(Duration::from_secs(30))).await;
    let client = engine(SEG, 1, 1);
    let started = tokio::time::Instant::now();
    timeout(LIMIT, async {
        let err = client
            .get(origin.url.parse().unwrap(), HeaderMap::new())
            .await
            .expect_err("invalid first segment returned headers");
        assert_eq!(
            err.to_string(),
            "incomplete HTTP framing after full payload"
        );
    })
    .await
    .expect("missing final chunk must time out");
    assert!(started.elapsed() >= Duration::from_secs(5));
    let records = origin.records();
    assert_eq!(records.len(), 2);
    assert_eq!(records[0].range.as_deref(), Some("bytes=0-0"));
    assert_eq!(records[1].sent, SEG);
}

#[tokio::test]
async fn weak_etag_fallback_accounts_for_the_probe() {
    timeout(LIMIT, weak_etag_fallback_accounts_for_the_probe_case())
        .await
        .unwrap();
}

async fn weak_etag_fallback_accounts_for_the_probe_case() {
    let origin = Origin::start(SEG, Fault::WeakTag).await;
    let response = engine(SEG, 2, 2)
        .get(origin.url.parse().unwrap(), HeaderMap::new())
        .await
        .unwrap();
    let stats = response.extensions().get::<Stats>().unwrap().clone();
    assert_eq!(stats.decision, "ineligible_object");
    assert_eq!(
        &response.into_body().collect().await.unwrap().to_bytes()[..],
        content(SEG)
    );
    let records = origin.records();
    assert_eq!(records.len(), 2);
    assert_eq!(records[1].range, None);
    assert_eq!(
        stats.upstream_bytes.load(Relaxed),
        records.iter().map(|r| r.sent as u64).sum::<u64>()
    );
    assert_eq!(stats.probe_bytes.load(Relaxed), 1);
}

#[tokio::test]
async fn progressive_range_starts_small_and_only_grows_on_demand() {
    timeout(
        LIMIT,
        progressive_range_starts_small_and_only_grows_on_demand_case(),
    )
    .await
    .unwrap();
}

async fn progressive_range_starts_small_and_only_grows_on_demand_case() {
    let start = 137;
    let len = 16 * SEG + start;
    let origin = Origin::start(len, Fault::None).await;
    let client = Engine::new(Config {
        threshold: 1,
        progressive: true,
        segment_size: 4 * SEG,
        concurrency: 8,
        ..Default::default()
    })
    .unwrap();
    let mut headers = HeaderMap::new();
    headers.insert(RANGE, format!("bytes={start}-").parse().unwrap());
    let response = client
        .get(origin.url.parse().unwrap(), headers)
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
    let stats = response.extensions().get::<Stats>().unwrap().clone();
    let mut body = response.into_body();
    let first = body.frame().await.unwrap().unwrap().into_data().unwrap();
    assert_eq!(first.len(), SEG);
    // Wait for the client to read both initial ranges without polling another frame.
    while stats.upstream_bytes.load(Relaxed) < (5 * SEG + 1) as u64 {
        sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(stats.requests.load(Relaxed), 3);
    assert_eq!(stats.peak_width.load(Relaxed), 2);
    let expected = content(len);
    assert_eq!(&first[..], &expected[start..start + SEG]);
    let tail = body.collect().await.unwrap().to_bytes();
    assert!(stats.peak_width.load(Relaxed) > 2);
    assert_eq!(&tail[..], &expected[start + SEG..]);
    assert_eq!(
        origin.records().iter().map(|r| r.sent).sum::<usize>(),
        len - start + 1
    );
}
