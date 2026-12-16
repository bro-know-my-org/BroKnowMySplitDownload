mod support;

use bkmsd_core::{Config, Engine, Stats, Traffic};
use http_body_util::BodyExt;
use std::sync::atomic::Ordering::Relaxed;
use support::{Fault, Origin};

fn engine(traffic: &Traffic) -> Engine {
    Engine::new(Config {
        threshold: 1,
        ..Default::default()
    })
    .unwrap()
    .with_traffic(traffic.clone())
}

#[tokio::test]
async fn live_totals_survive_cancellation_and_keep_requests_independent() {
    let traffic = Traffic::default();
    let client = engine(&traffic);
    let origin = Origin::start(4096, Fault::WeakTag).await;
    for i in 0..2 {
        let response = client
            .clone()
            .get(origin.url.parse().unwrap(), Default::default())
            .await
            .unwrap();
        let stats = response.extensions().get::<Stats>().unwrap().clone();
        assert_eq!(stats.requests.load(Relaxed), 2);
        assert_eq!(stats.upstream_bytes.load(Relaxed), 1);
        assert_eq!(traffic.probe_bytes.load(Relaxed), i + 1);
        assert_eq!(traffic.upstream_bytes.load(Relaxed), i + 1);
        if i == 1 {
            response.into_body().collect().await.unwrap();
            assert_eq!(stats.upstream_bytes.load(Relaxed), 4097);
        }
    }
    assert_eq!(traffic.requests.load(Relaxed), 4);
    assert_eq!(traffic.upstream_bytes.load(Relaxed), 4098);
}

#[tokio::test]
async fn failed_segments_keep_partial_payload_and_retries() {
    let traffic = Traffic::default();
    let client = engine(&traffic);
    let origin = Origin::start(65536, Fault::ShortAlways(4096)).await;
    let result = client
        .get(origin.url.parse().unwrap(), Default::default())
        .await;
    assert!(result.is_err());
    assert_eq!(traffic.requests.load(Relaxed), 4);
    assert_eq!(traffic.retries.load(Relaxed), 2);
    assert_eq!(traffic.rate_limits.load(Relaxed), 0);
    assert_eq!(traffic.probe_bytes.load(Relaxed), 1);
    assert_eq!(traffic.upstream_bytes.load(Relaxed), 1 + 3 * 4096);
}

#[tokio::test]
async fn rate_limited_segment_counts_both_attempts() {
    let traffic = Traffic::default();
    let origin = Origin::start(
        4096,
        Fault::Unavailable {
            status: 429,
            persistent: false,
        },
    )
    .await;
    let response = engine(&traffic)
        .get(origin.url.parse().unwrap(), Default::default())
        .await
        .unwrap();
    response.into_body().collect().await.unwrap();
    assert_eq!(traffic.requests.load(Relaxed), 3);
    assert_eq!(traffic.rate_limits.load(Relaxed), 1);
    assert_eq!(traffic.retries.load(Relaxed), 1);
    assert_eq!(traffic.upstream_bytes.load(Relaxed), 4097);
}
