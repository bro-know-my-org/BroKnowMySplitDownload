use super::*;
use std::{sync::Arc, time::Instant};
use tokio::{sync::Barrier, task::JoinSet};

const SIZE: usize = 16 * LEN;

fn bytes(origin: &Origin, skip: usize) -> (usize, usize) {
    let mut data = 0;
    let mut probes = 0;
    for record in origin.records().into_iter().skip(skip) {
        if record.range.as_deref() == Some("bytes=0-0") {
            assert_eq!(record.sent, 1);
            probes += record.sent;
        } else {
            data += record.sent;
        }
    }
    (data, probes)
}

async fn case(n: usize, state: &str, warm: usize, expected: &Arc<[u8]>) {
    let origin = Origin::start(SIZE, Fault::None).await;
    let dir = tempfile::tempdir().unwrap();
    let (mut proxy, addr) = serve_with_capacity(&origin, dir.path(), "64").await;
    if warm > 0 {
        let range = format!("0-{}", warm - 1);
        get(
            &addr,
            (warm != SIZE).then_some(range.as_str()),
            0..warm,
            expected,
        )
        .await;
        assert_eq!(bytes(&origin, 0), (warm, 1));
    }
    let before = origin.records().len();
    let gate = Arc::new(Barrier::new(n + 1));
    let mut clients = JoinSet::new();
    for _ in 0..n {
        let (gate, addr, expected) = (gate.clone(), addr.clone(), expected.clone());
        clients.spawn(async move {
            gate.wait().await;
            get(&addr, None, 0..SIZE, &expected).await;
        });
    }
    let start = Instant::now();
    gate.wait().await;
    while let Some(result) = clients.join_next().await {
        result.unwrap();
    }
    let elapsed = start.elapsed();
    let (data, probes) = bytes(&origin, before);
    println!(
        "clients={n} state={state} origin_bytes={data} probe_bytes={probes} elapsed={elapsed:?}"
    );
    assert_eq!((data, probes), (SIZE - warm, n));
    proxy.kill().await.unwrap();
}

#[tokio::test]
#[ignore = "release process benchmark with 16 MiB objects"]
async fn cache_matrix() {
    let expected: Arc<[u8]> = content(SIZE).into();
    for n in [1, 4, 16, 32] {
        for (state, warm) in [("cold", 0), ("hot", SIZE), ("half", SIZE / 2)] {
            timeout(Duration::from_secs(120), case(n, state, warm, &expected))
                .await
                .expect("cache matrix case timed out");
        }
    }
}
