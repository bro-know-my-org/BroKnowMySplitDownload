#![cfg(unix)]

use std::{io::ErrorKind, net::SocketAddr, process::Stdio, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    process::{Child, Command},
    time::{sleep, timeout},
};

async fn start(args: &[&str]) -> (Child, SocketAddr) {
    let mut child = Command::new(env!("CARGO_BIN_EXE_bkmsd"))
        .arg("--no-accelerate")
        .args(args)
        .args(["--listen", "127.0.0.1:0"])
        .kill_on_drop(true)
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut line = String::new();
    BufReader::new(child.stderr.as_mut().unwrap())
        .read_line(&mut line)
        .await
        .unwrap();
    let addr = line.trim().strip_prefix("Listening on http://").unwrap();
    (child, addr.parse().unwrap())
}

async fn signal(child: &mut Child, addr: SocketAddr, sig: &str) {
    let status = Command::new("kill")
        .args([sig, &child.id().unwrap().to_string()])
        .status()
        .await
        .unwrap();
    assert!(status.success());
    loop {
        match TcpStream::connect(addr).await {
            Ok(_) => sleep(Duration::from_millis(10)).await,
            Err(e) if e.kind() == ErrorKind::ConnectionRefused => break,
            Err(e) if e.kind() == ErrorKind::ConnectionReset => {
                sleep(Duration::from_millis(10)).await
            }
            Err(e) => panic!("{e}"),
        }
    }
    assert!(child.try_wait().unwrap().is_none(), "exited before drain");
}

async fn headers(stream: &mut BufReader<TcpStream>) -> String {
    let mut head = String::new();
    while !head.ends_with("\r\n\r\n") {
        assert_ne!(stream.read_line(&mut head).await.unwrap(), 0, "{head}");
    }
    head
}

async fn begin_get(addr: SocketAddr, origin: &TcpListener) -> (BufReader<TcpStream>, TcpStream) {
    let mut client = BufReader::new(TcpStream::connect(addr).await.unwrap());
    client
        .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .unwrap();
    let mut peer = BufReader::new(origin.accept().await.unwrap().0);
    assert!(headers(&mut peer).await.starts_with("GET / "));
    peer.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\na")
        .await
        .unwrap();
    assert!(headers(&mut client).await.starts_with("HTTP/1.1 200 "));
    assert_eq!(client.read_u8().await.unwrap(), b'a');
    (client, peer.into_inner())
}

#[tokio::test]
async fn serve_term_drains_response_and_closes_idle_keepalive() {
    timeout(Duration::from_secs(5), async {
        let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", origin.local_addr().unwrap());
        let (mut child, addr) = start(&["serve", "--upstream", &url]).await;
        let (mut idle, mut first) = begin_get(addr, &origin).await;
        first.write_all(b"b").await.unwrap();
        assert_eq!(idle.read_u8().await.unwrap(), b'b');
        let (mut active, mut peer) = begin_get(addr, &origin).await;
        assert!(
            timeout(Duration::from_millis(50), idle.read_u8())
                .await
                .is_err(),
            "keep-alive closed before SIGTERM"
        );
        signal(&mut child, addr, "-TERM").await;
        assert_eq!(idle.read(&mut [0]).await.unwrap(), 0);
        peer.write_all(b"b").await.unwrap();
        assert_eq!(active.read_u8().await.unwrap(), b'b');
        assert_eq!(active.read(&mut [0]).await.unwrap(), 0);
        assert!(child.wait().await.unwrap().success());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn forward_int_drains_connect_tunnel() {
    timeout(Duration::from_secs(5), async {
        let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let dest = origin.local_addr().unwrap();
        let (mut child, addr) = start(&["forward", "--tunnel-only"]).await;
        let mut tunnel = BufReader::new(TcpStream::connect(addr).await.unwrap());
        let request = format!("CONNECT {dest} HTTP/1.1\r\nHost: {dest}\r\n\r\n");
        tunnel.write_all(request.as_bytes()).await.unwrap();
        assert!(headers(&mut tunnel).await.starts_with("HTTP/1.1 200 "));
        let (mut peer, _) = origin.accept().await.unwrap();
        signal(&mut child, addr, "-INT").await;
        tunnel.write_all(b"x").await.unwrap();
        assert_eq!(peer.read_u8().await.unwrap(), b'x');
        peer.write_all(b"y").await.unwrap();
        assert_eq!(tunnel.read_u8().await.unwrap(), b'y');
        drop(tunnel);
        drop(peer);
        assert!(child.wait().await.unwrap().success());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn stalled_response_cannot_block_exit_indefinitely() {
    timeout(Duration::from_secs(15), async {
        let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", origin.local_addr().unwrap());
        let (mut child, addr) = start(&["serve", "--upstream", &url]).await;
        let (mut active, _peer) = begin_get(addr, &origin).await;
        let start = tokio::time::Instant::now();
        signal(&mut child, addr, "-TERM").await;
        assert!(child.wait().await.unwrap().success());
        assert!(start.elapsed() >= Duration::from_secs(10));
        assert_eq!(active.read(&mut [0]).await.unwrap(), 0);
    })
    .await
    .unwrap();
}
