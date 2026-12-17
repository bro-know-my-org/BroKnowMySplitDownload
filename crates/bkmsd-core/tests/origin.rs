mod support;

use std::time::Duration;
use support::{Fault, Origin, content};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpStream,
    time::timeout,
};

async fn request(origin: &Origin, range: &str) -> BufReader<TcpStream> {
    let url: http::Uri = origin.url.parse().unwrap();
    let host = url.authority().unwrap().as_str();
    let mut socket = TcpStream::connect(host).await.unwrap();
    let get = format!(
        "GET /object HTTP/1.1\r\nHost: {host}\r\nRange: bytes={range}\r\nIf-Match: \"v1\"\r\nAccept-Encoding: identity\r\n\r\n"
    );
    socket.write_all(get.as_bytes()).await.unwrap();
    BufReader::new(socket)
}

async fn headers(reader: &mut BufReader<TcpStream>) -> String {
    let mut head = String::new();
    while !head.ends_with("\r\n\r\n") {
        assert_ne!(reader.read_line(&mut head).await.unwrap(), 0);
    }
    head
}

async fn fetch(origin: &Origin, range: &str) -> (String, Vec<u8>) {
    let mut reader = request(origin, range).await;
    let head = headers(&mut reader).await;
    let mut body = Vec::new();
    reader.read_to_end(&mut body).await.unwrap();
    (head, body)
}

#[tokio::test]
async fn deterministic_slice_and_request_log() {
    let origin = Origin::start(9, Fault::None).await;
    let (head, body) = fetch(&origin, "2-5").await;
    assert!(head.starts_with("HTTP/1.1 206 "));
    assert!(head.contains("Content-Range: bytes 2-5/9\r\n"));
    assert_eq!(body, [60, 218, 120, 23]);
    assert_eq!(body, content(9)[2..6]);
    let record = &origin.records()[0];
    assert_eq!(record.range.as_deref(), Some("bytes=2-5"));
    assert_eq!(record.if_match.as_deref(), Some("\"v1\""));
    assert_eq!(record.accept_encoding.as_deref(), Some("identity"));
    assert_eq!(record.sent, 4);
}

#[tokio::test]
async fn empty_object_rejects_probe() {
    let origin = Origin::start(0, Fault::None).await;
    let (head, body) = fetch(&origin, "0-0").await;
    assert!(head.starts_with("HTTP/1.1 416 "));
    assert!(head.contains("Content-Range: bytes */0\r\n"));
    assert!(body.is_empty());
}

#[tokio::test]
async fn premature_eof_once_then_resume() {
    let origin = Origin::start(8, Fault::ShortOnce(3)).await;
    assert_eq!(fetch(&origin, "0-0").await.1, [0]);
    let (head, mut body) = fetch(&origin, "0-7").await;
    assert!(head.contains("Content-Length: 8\r\n"));
    assert_eq!(body.len(), 3);
    body.extend(fetch(&origin, "3-7").await.1);
    assert_eq!(body, content(8));
    let sent: Vec<_> = origin.records().iter().map(|r| r.sent).collect();
    assert_eq!(sent, [1, 3, 5]);
}

#[tokio::test]
async fn ignored_probe_returns_whole_object() {
    let origin = Origin::start(8, Fault::IgnoreRange).await;
    let (head, body) = fetch(&origin, "0-0").await;
    assert!(head.starts_with("HTTP/1.1 200 "));
    assert!(!head.contains("Content-Range"));
    assert_eq!(body, content(8));
}

#[tokio::test]
async fn incorrect_bounds_preserve_payload() {
    let origin = Origin::start(8, Fault::BadRange).await;
    let (head, body) = fetch(&origin, "2-5").await;
    assert!(head.contains("Content-Range: bytes 3-5/8\r\n"));
    assert_eq!(body, content(8)[2..6]);
}

#[tokio::test]
async fn validator_changes_after_probe() {
    let origin = Origin::start(8, Fault::ChangeEtag).await;
    assert!(fetch(&origin, "0-0").await.0.contains("ETag: \"v1\""));
    assert!(fetch(&origin, "0-7").await.0.contains("ETag: \"v2\""));
}

const LIMIT: Duration = Duration::from_secs(10);
const QUIET: Duration = Duration::from_millis(50);

#[tokio::test]
async fn slow_first_slice_allows_later_slice_to_finish() {
    let origin = Origin::start(8, Fault::HoldHead).await;
    let mut first = request(&origin, "0-3").await;
    timeout(LIMIT, origin.gate.ready.notified()).await.unwrap();
    assert!(timeout(QUIET, first.fill_buf()).await.is_err());
    assert_eq!(
        timeout(LIMIT, fetch(&origin, "4-7")).await.unwrap().1,
        content(8)[4..]
    );
    assert_eq!(origin.records()[0].sent, 0);
    origin.gate.release.notify_one();
    headers(&mut first).await;
    let mut body = Vec::new();
    first.read_to_end(&mut body).await.unwrap();
    assert_eq!(body, content(8)[..4]);
}

#[tokio::test]
async fn payload_precedes_delayed_zero_chunk() {
    let origin = Origin::start(8, Fault::HoldEnd).await;
    let mut reader = request(&origin, "0-7").await;
    assert!(
        headers(&mut reader)
            .await
            .contains("Transfer-Encoding: chunked")
    );
    let mut frame = [0; 13];
    timeout(LIMIT, reader.read_exact(&mut frame))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&frame[..3], b"8\r\n");
    assert_eq!(frame[3..11], content(8));
    assert_eq!(&frame[11..], b"\r\n");
    assert!(timeout(QUIET, reader.fill_buf()).await.is_err());
    origin.gate.release.notify_one();
    let mut end = Vec::new();
    timeout(LIMIT, reader.read_to_end(&mut end))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(end, b"0\r\n\r\n");
    assert_eq!(origin.records()[0].sent, 8);
}
