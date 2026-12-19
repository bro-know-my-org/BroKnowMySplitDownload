mod support;

use bkmsd_core::{Config, DecisionReason, Engine, Prefix, Stats, Traffic, TrafficDetails};
use http_body_util::BodyExt;
use std::{sync::atomic::Ordering::Relaxed, time::Duration};
use support::{Fault, Origin};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    time::{sleep, timeout},
};

fn engine(traffic: &Traffic, details: &TrafficDetails) -> Engine {
    Engine::new(Config {
        threshold: 1,
        ..Default::default()
    })
    .unwrap()
    .with_traffic_details(traffic.clone(), details.clone())
}

#[tokio::test]
async fn live_totals_survive_cancellation_and_keep_requests_independent() {
    let traffic = Traffic::default();
    let details = TrafficDetails::default();
    let client = engine(&traffic, &details);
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
        assert_eq!(
            stats.observation().reason,
            Some(DecisionReason::WeakValidator)
        );
        assert!(stats.observation().first_byte_millis.is_none());
        assert_eq!(traffic.probe_bytes.load(Relaxed), i + 1);
        assert_eq!(traffic.upstream_bytes.load(Relaxed), i + 1);
        if i == 1 {
            response.into_body().collect().await.unwrap();
            assert_eq!(stats.upstream_bytes.load(Relaxed), 4097);
            assert!(stats.observation().first_byte_millis.is_some());
        }
    }
    assert_eq!(traffic.requests.load(Relaxed), 4);
    assert_eq!(traffic.upstream_bytes.load(Relaxed), 4098);
    assert_eq!(details.probe_payload_bytes.load(Relaxed), 2);
    assert_eq!(details.stream_bytes.load(Relaxed), 4096);
}

#[tokio::test]
async fn failed_segments_keep_partial_payload_and_retries() {
    let traffic = Traffic::default();
    let details = TrafficDetails::default();
    let client = engine(&traffic, &details);
    let origin = Origin::start(65536, Fault::ShortAlways(4096)).await;
    let stats = Stats::default();
    let result = client
        .get_tracked(
            origin.url.parse().unwrap(),
            Default::default(),
            stats.clone(),
        )
        .await;
    assert!(result.is_err());
    assert_eq!(traffic.requests.load(Relaxed), 4);
    assert_eq!(traffic.retries.load(Relaxed), 2);
    assert_eq!(traffic.rate_limits.load(Relaxed), 0);
    assert_eq!(traffic.probe_bytes.load(Relaxed), 1);
    assert_eq!(traffic.upstream_bytes.load(Relaxed), 1 + 3 * 4096);
    assert_eq!(details.segment_requests.load(Relaxed), 3);
    assert_eq!(details.retry_requests.load(Relaxed), 2);
    assert_eq!(details.segment_bytes.load(Relaxed), 3 * 4096);
    assert_eq!(details.retry_bytes.load(Relaxed), 2 * 4096);
    assert_eq!(details.discarded_segment_bytes.load(Relaxed), 3 * 4096);
    let observation = stats.observation();
    assert_eq!(observation.discarded_segment_bytes, 3 * 4096);
    assert_eq!(observation.peak_concurrency, 1);
    assert_eq!(observation.segments, 1);
    assert!(observation.first_byte_millis.is_none());
}

#[tokio::test]
async fn rate_limited_segment_counts_both_attempts() {
    let traffic = Traffic::default();
    let details = TrafficDetails::default();
    let origin = Origin::start(
        4096,
        Fault::Unavailable {
            status: 429,
            persistent: false,
        },
    )
    .await;
    let response = engine(&traffic, &details)
        .get(origin.url.parse().unwrap(), Default::default())
        .await
        .unwrap();
    let stats = response.extensions().get::<Stats>().unwrap().clone();
    response.into_body().collect().await.unwrap();
    assert_eq!(traffic.requests.load(Relaxed), 3);
    assert_eq!(traffic.rate_limits.load(Relaxed), 1);
    assert_eq!(traffic.retries.load(Relaxed), 1);
    assert_eq!(traffic.upstream_bytes.load(Relaxed), 4097);
    assert_eq!(details.segment_bytes.load(Relaxed), 4096);
    assert_eq!(details.retry_bytes.load(Relaxed), 4096);
    assert_eq!(details.discarded_segment_bytes.load(Relaxed), 0);
    assert_eq!(
        stats.observation().reason,
        Some(DecisionReason::OriginLimited)
    );
}

#[tokio::test]
async fn reused_probe_body_is_only_stream_payload() {
    let traffic = Traffic::default();
    let details = TrafficDetails::default();
    let origin = Origin::start(4096, Fault::IgnoreRange).await;
    let response = engine(&traffic, &details)
        .get(origin.url.parse().unwrap(), Default::default())
        .await
        .unwrap();
    let stats = response.extensions().get::<Stats>().unwrap().clone();
    response.into_body().collect().await.unwrap();
    assert_eq!(traffic.requests.load(Relaxed), 1);
    assert_eq!(details.probe_requests.load(Relaxed), 1);
    assert_eq!(details.probe_payload_bytes.load(Relaxed), 0);
    assert_eq!(traffic.probe_bytes.load(Relaxed), 0);
    assert_eq!(details.stream_bytes.load(Relaxed), 4096);
    assert_eq!(
        stats.observation().reason,
        Some(DecisionReason::RangeUnsupported)
    );
    assert!(stats.observation().probe_millis.is_some());
}

#[tokio::test]
async fn malformed_probe_preserves_the_error_and_accounts_for_read_payload() {
    let traffic = Traffic::default();
    let details = TrafficDetails::default();
    let stats = Stats::default();
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let uri = format!("http://{}/file", origin.local_addr().unwrap());
    let serve = async {
        let (socket, _) = origin.accept().await.unwrap();
        let mut lines = BufReader::new(socket).lines();
        while lines
            .next_line()
            .await
            .unwrap()
            .is_some_and(|line| !line.is_empty())
        {}
        lines.into_inner().into_inner().write_all(
            b"HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-0/10\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n2\r\nab\r\n0\r\n\r\n",
        ).await.unwrap();
    };
    let client = engine(&traffic, &details);
    let fetch = client.get_tracked(uri.parse().unwrap(), Default::default(), stats.clone());
    let (result, ()) = timeout(Duration::from_secs(5), async { tokio::join!(fetch, serve) })
        .await
        .unwrap();
    assert_eq!(result.unwrap_err().to_string(), "oversized segment");
    assert_eq!(traffic.requests.load(Relaxed), 1);
    assert_eq!(traffic.probe_bytes.load(Relaxed), 0);
    assert_eq!(details.probe_payload_bytes.load(Relaxed), 2);
    assert_eq!(
        stats.observation().reason,
        Some(DecisionReason::ProbeFailed)
    );
}

#[tokio::test]
async fn resume_and_retry_retain_only_new_useful_payload() {
    let traffic = Traffic::default();
    let details = TrafficDetails::default();
    let origin = Origin::start(8192, Fault::ShortOnce(1024)).await;
    let response = engine(&traffic, &details)
        .get_resuming(
            origin.url.parse().unwrap(),
            Default::default(),
            Stats::default(),
            Some(Prefix {
                bytes: 4096,
                total: 8192,
                etag: "\"v1\"".parse().unwrap(),
            }),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), 206);
    assert_eq!(
        response
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .len(),
        4096
    );
    assert_eq!(details.segment_bytes.load(Relaxed), 4096);
    assert_eq!(details.retry_bytes.load(Relaxed), 3072);
    assert_eq!(details.discarded_segment_bytes.load(Relaxed), 0);
}

#[tokio::test]
async fn cancel_discards_completed_staged_and_reordered_segments() {
    let traffic = Traffic::default();
    let details = TrafficDetails::default();
    let client = Engine::new(Config {
        threshold: 1,
        concurrency: 3,
        segment_size: 4096,
        window_size: 12288,
        ..Default::default()
    })
    .unwrap()
    .with_traffic_details(traffic.clone(), details.clone());
    let origin = Origin::start(12288, Fault::HoldHead).await;
    let stats = Stats::default();
    let transfer = client.get_tracked(
        origin.url.parse().unwrap(),
        Default::default(),
        stats.clone(),
    );
    let release_head = async {
        origin.gate.ready.notified().await;
        while stats.observation().segment_bytes < 8192 {
            sleep(Duration::from_millis(1)).await;
        }
        assert!(stats.observation().peak_concurrency >= 2);
        assert!(stats.observation().first_byte_millis.is_none());
        origin.gate.release.notify_one();
    };
    timeout(Duration::from_secs(5), async {
        let (result, ()) = tokio::join!(transfer, release_head);
        assert_eq!(stats.observation().segment_bytes, 12288);
        assert!(stats.observation().first_byte_millis.is_some());
        assert!(stats.workers_active());
        drop(result.unwrap());
        while stats.workers_active() {
            sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(details.discarded_segment_bytes.load(Relaxed), 12288);
        assert_eq!(stats.finished_observation().discarded_segment_bytes, 12288);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn staged_responses_expose_worker_lifetime_without_meters() {
    let client = Engine::new(Config {
        threshold: 1,
        ..Default::default()
    })
    .unwrap();
    let origin = Origin::start(4096, Fault::None).await;
    for tracked in [false, true] {
        let uri = origin.url.parse().unwrap();
        let response = if tracked {
            client
                .get_tracked(uri, Default::default(), Stats::default())
                .await
        } else {
            client.get(uri, Default::default()).await
        }
        .unwrap();
        let stats = response.extensions().get::<Stats>().unwrap().clone();
        assert!(stats.workers_active());
        drop(response);
        timeout(Duration::from_secs(5), async {
            while stats.workers_active() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        if tracked {
            assert_eq!(stats.finished_observation().discarded_segment_bytes, 4096);
        }
    }
}
