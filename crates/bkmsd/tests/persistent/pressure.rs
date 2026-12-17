use super::*;
use std::{fs, os::unix::fs::MetadataExt, time::Instant};

fn sample(proxy: &Child, dir: &Path, phase: &str) -> u64 {
    let proc = format!("/proc/{}", proxy.id().unwrap());
    let fds = fs::read_dir(format!("{proc}/fd")).unwrap().count();
    let status = fs::read_to_string(format!("{proc}/status")).unwrap();
    let rss = status.lines().find(|l| l.starts_with("VmRSS:")).unwrap();
    let io = fs::read_to_string(format!("{proc}/io")).unwrap();
    let counter = |key: &str| -> u64 {
        io.lines()
            .find_map(|line| line.strip_prefix(key))
            .unwrap()
            .trim()
            .parse()
            .unwrap()
    };
    let (mut files, mut logical, mut allocated) = (0, 0, 0);
    for entry in dir.join("bkmsd-extents-v1").read_dir().unwrap() {
        let entry = entry.unwrap();
        if entry.file_name() == ".lock" {
            continue;
        }
        let meta = entry.metadata().unwrap();
        files += 1;
        logical += meta.len();
        allocated += meta.blocks() * 512;
    }
    eprintln!(
        "{phase} {rss} fd={fds} files={files} logical={logical} allocated={allocated} rchar={} write_bytes={}",
        counter("rchar:"),
        counter("write_bytes:")
    );
    assert!(logical <= 8 << 20 && files <= 16_384);
    counter("rchar:")
}

#[tokio::test]
#[ignore = "Linux cache pressure and resource sampling"]
async fn pressure() {
    let rounds = std::env::var("BKMSD_ROUNDS").map_or(8, |s| s.parse::<usize>().unwrap());
    assert!(rounds > 0, "BKMSD_ROUNDS must be positive");
    let len = 16 * LEN;
    let expected = content(len);
    let origin = Origin::start(len, Fault::None).await;
    let dir = tempfile::tempdir().unwrap();
    #[cfg(not(feature = "heap-profile"))]
    let startup = serve(&origin, dir.path());
    #[cfg(feature = "heap-profile")]
    let startup = start_proxy(&origin, dir.path(), "8", &["--stats-secs", "1"]);
    let (mut proxy, addr) = timeout(Duration::from_secs(10), startup)
        .await
        .expect("proxy startup timed out");
    #[cfg(feature = "heap-profile")]
    let mut samples = {
        let mut lines = BufReader::new(proxy.stderr.take().unwrap()).lines();
        let (tx, rx) = tokio::sync::watch::channel(String::new());
        tokio::spawn(async move {
            while let Ok(Some(line)) = lines.next_line().await {
                if tx.send(line).is_err() {
                    break;
                }
            }
        });
        rx
    };
    let traffic = |requests: usize| {
        let batch = origin.take_records();
        assert_eq!(
            batch
                .iter()
                .filter(|r| r.range.as_deref() == Some("bytes=0-0") && r.sent == 1)
                .count(),
            requests
        );
        batch.iter().map(|r| r.sent).sum::<usize>() - requests
    };
    for phase in ["cold", "warm"] {
        for i in 1..=1024 {
            let offset = i * 32;
            let range = format!("{offset}-{}", offset + 15);
            timeout(
                Duration::from_secs(10),
                get(&addr, Some(&range), offset..offset + 16, &expected),
            )
            .await
            .unwrap();
        }
        assert_eq!(traffic(1024), if phase == "cold" { 16384 } else { 0 });
        sample(&proxy, dir.path(), phase);
    }
    let start = Instant::now();
    for round in 0..rounds {
        timeout(Duration::from_secs(30), get(&addr, None, 0..len, &expected))
            .await
            .unwrap();
        let sent = traffic(1);
        assert_eq!(sent, if round == 0 { len - 16384 } else { 8 * LEN });
        eprintln!(
            "round={round} elapsed={:?} upstream={sent}",
            start.elapsed()
        );
        let read = sample(&proxy, dir.path(), "scan");
        for i in 1..=128 {
            let offset = len - i * 32;
            let range = format!("{offset}-{}", offset + 15);
            timeout(
                Duration::from_secs(10),
                get(&addr, Some(&range), offset..offset + 16, &expected),
            )
            .await
            .unwrap();
        }
        assert_eq!(traffic(128), 0);
        let delta = sample(&proxy, dir.path(), "hot tail") - read;
        eprintln!("2048 B delivered, process rchar delta={delta}");
        #[cfg(feature = "heap-profile")]
        if round == 0 || (round + 1) % 100 == 0 || round + 1 == rounds {
            // Allow response tasks to retire, then wait for a fresh idle sample.
            tokio::time::sleep(Duration::from_millis(100)).await;
            samples.mark_unchanged();
            timeout(Duration::from_secs(4), samples.changed())
                .await
                .unwrap()
                .unwrap();
            let stats: serde_json::Value = serde_json::from_str(&samples.borrow()).unwrap();
            let live = stats["live_heap_bytes"].as_u64().unwrap();
            let count = stats["live_allocations"].as_u64().unwrap();
            eprintln!("idle round={round} live_heap_bytes={live} live_allocations={count}");
            sample(&proxy, dir.path(), "idle");
        }
    }
    proxy.kill().await.unwrap();
}
