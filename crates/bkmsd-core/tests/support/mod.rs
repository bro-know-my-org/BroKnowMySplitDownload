#![allow(dead_code)] // Each integration test compiles its own subset of this fixture.

use std::{
    io,
    ops::Range,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    task::{JoinHandle, JoinSet},
    time::{Instant, sleep, sleep_until},
};

#[derive(Clone, Copy)]
pub enum Fault {
    None,
    ShortOnce(usize),
    ShortAlways(usize),
    Cuts([usize; 2]),
    StallOnce(usize),
    Unavailable { status: u16, persistent: bool },
    IgnoreRange,
    WeakTag,
    BadRange,
    ChangeEtag,
    HoldHead,
    HoldEnd,
    HoldSecond,
    DelayedEnd(Duration),
    WeakNetwork(u32),
}

#[derive(Clone, Debug)]
pub struct Record {
    pub range: Option<String>,
    pub if_match: Option<String>,
    pub accept_encoding: Option<String>,
    pub sent: usize,
    pub at: Instant,
}

type Log = Arc<Mutex<Vec<Record>>>;

#[derive(Clone, Copy, Debug)]
pub enum Rate {
    PerConnection(usize),
    Aggregate(usize),
}

#[derive(Default)]
struct Meter {
    active: usize,
    peak: usize,
    next: Option<Instant>,
}

struct Connection(Arc<Mutex<Meter>>);

impl Drop for Connection {
    fn drop(&mut self) {
        self.0.lock().unwrap().active -= 1;
    }
}

#[derive(Default)]
pub struct Gate {
    pub ready: tokio::sync::Notify,
    pub release: tokio::sync::Notify,
}
pub struct Origin {
    pub gate: Arc<Gate>,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    meter: Arc<Mutex<Meter>>,
    pub url: String,
    log: Log,
    server: JoinHandle<()>,
}

impl Origin {
    pub async fn start(len: usize, fault: Fault) -> Self {
        Self::serve(len, fault, None).await
    }

    pub async fn limited(len: usize, rate: Rate) -> Self {
        Self::serve(len, Fault::None, Some(rate)).await
    }

    pub fn peak_connections(&self) -> usize {
        self.meter.lock().unwrap().peak
    }

    async fn serve(len: usize, fault: Fault, rate: Option<Rate>) -> Self {
        let meter = Arc::<Mutex<Meter>>::default();
        let shared = meter.clone();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/object", listener.local_addr().unwrap());
        let log = Log::default();
        let requests = log.clone();
        let gate = Arc::<Gate>::default();
        let signals = gate.clone();
        let (stop, mut done) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let mut connections = JoinSet::new();
            loop {
                tokio::select! {
                    result = listener.accept() => {
                        let (stream, _) = result.unwrap();
                        let connection = Connection(shared.clone());
                        {
                            let mut meter = shared.lock().unwrap();
                            meter.active += 1;
                            meter.peak = meter.peak.max(meter.active);
                        }
                        connections.spawn(respond(stream, len, fault, requests.clone(), rate, connection, signals.clone()));
                    }
                    Some(result) = connections.join_next(), if !connections.is_empty() => check(result),
                    _ = &mut done => {
                        while let Some(result) = connections.try_join_next() {check(result);}
                        break;
                    }
                }
            }
        });
        Self {
            url,
            log,
            server,
            meter,
            gate,
            stop: Some(stop),
        }
    }

    pub async fn finish(mut self) {
        let _ = self.stop.take().unwrap().send(());
        (&mut self.server).await.unwrap();
    }

    // Only call between completed batches, when no response is updating the log.
    pub fn take_records(&self) -> Vec<Record> {
        std::mem::take(&mut *self.log.lock().unwrap())
    }

    pub fn records(&self) -> Vec<Record> {
        self.log.lock().unwrap().clone()
    }
}

impl Drop for Origin {
    fn drop(&mut self) {
        self.server.abort();
    }
}

// Position-dependent bytes let tests request arbitrary slices without allocating the object.
fn byte(offset: usize) -> u8 {
    ((offset as u64).wrapping_mul(0x9e3779b97f4a7c15) >> 56) as u8
}

pub fn content(len: usize) -> Vec<u8> {
    (0..len).map(byte).collect()
}

fn slice(header: &str, len: usize) -> Option<Range<usize>> {
    let (first, last) = header.strip_prefix("bytes=")?.split_once('-')?;
    let start = first.parse().ok()?;
    let end = if last.is_empty() {
        len
    } else {
        last.parse::<usize>().ok()?.saturating_add(1).min(len)
    };
    (start < end).then_some(start..end)
}

fn check(result: Result<io::Result<()>, tokio::task::JoinError>) {
    if let Err(e) = result.unwrap() {
        use io::ErrorKind::*;
        assert!(
            matches!(
                e.kind(),
                BrokenPipe | ConnectionReset | ConnectionAborted | NotConnected
            ),
            "{e}"
        );
    }
}

async fn respond(
    socket: TcpStream,
    len: usize,
    fault: Fault,
    log: Log,
    rate: Option<Rate>,
    connection: Connection,
    gate: Arc<Gate>,
) -> io::Result<()> {
    let mut reader = BufReader::new(socket);
    let mut lines = (&mut reader).lines();
    let mut fields = http::HeaderMap::new();
    if lines.next_line().await?.is_none() {
        return Ok(());
    }
    loop {
        let Some(line) = lines.next_line().await? else {
            return Ok(());
        };
        if line.is_empty() {
            break;
        }
        if let Some((name, value)) = line.split_once(':') {
            fields.insert(
                http::HeaderName::from_bytes(name.as_bytes()).unwrap(),
                value.trim().parse().unwrap(),
            );
        }
    }
    let mut socket = reader.into_inner();
    let field = |name: &str| fields.get(name)?.to_str().ok().map(String::from);
    let range = field("range");
    let probe = range.as_deref() == Some("bytes=0-0");
    let (index, first_data, attempt) = {
        let mut records = log.lock().unwrap();
        let attempt = records
            .iter()
            .filter(|r| r.range.as_deref() != Some("bytes=0-0"))
            .take(if matches!(fault, Fault::WeakNetwork(_)) {
                2
            } else {
                1
            })
            .count();
        records.push(Record {
            range: range.clone(),
            if_match: field("if-match"),
            accept_encoding: field("accept-encoding"),
            sent: 0,
            at: Instant::now(),
        });
        (records.len() - 1, attempt == 0, attempt)
    };

    let fault = if probe && !matches!(fault, Fault::IgnoreRange | Fault::WeakTag) {
        Fault::None
    } else if let Fault::WeakNetwork(seed) = fault {
        // Count data attempts separately so concurrent probes cannot consume a cut.
        let random = seed.wrapping_add(attempt as u32).wrapping_mul(0x9e3779b9);
        sleep(Duration::from_millis(3 + u64::from(random % 11))).await;
        if attempt < 2 {
            Fault::ShortAlways(8192 + (random >> 16) as usize)
        } else {
            Fault::DelayedEnd(Duration::from_millis(20))
        }
    } else {
        fault
    };
    if let Fault::Unavailable { status, persistent } = fault
        && (first_data || persistent)
    {
        let delay = if persistent { 1 } else { 2 };
        let reply = format!(
            "HTTP/1.1 {status} Busy\r\nRetry-After: {delay}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        );
        return socket.write_all(reply.as_bytes()).await;
    }
    let (status, span, bounds) = match range {
        Some(value) if !matches!(fault, Fault::IgnoreRange) => {
            let Some(span) = slice(&value, len) else {
                return socket.write_all(format!(
                    "HTTP/1.1 416 Range Not Satisfiable\r\nContent-Range: bytes */{len}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                ).as_bytes()).await;
            };
            let start = span.start + usize::from(matches!(fault, Fault::BadRange));
            let bounds = format!("Content-Range: bytes {start}-{}/{len}\r\n", span.end - 1);
            ("206 Partial Content", span, bounds)
        }
        _ => ("200 OK", 0..len, String::new()),
    };
    if matches!(fault, Fault::HoldHead) && span.start == 0 {
        gate.ready.notify_one();
        gate.release.notified().await;
    }
    if matches!(fault, Fault::HoldSecond) && span.start != 0 {
        gate.ready.notify_one();
        match socket.read(&mut [0]).await {
            Ok(0) => (),
            Err(e) if e.kind() == io::ErrorKind::ConnectionReset => (),
            other => panic!("expected client disconnect, got {other:?}"),
        }
        gate.release.notify_one();
        return Ok(());
    }
    let version = if matches!(fault, Fault::ChangeEtag) {
        2
    } else {
        1
    };
    let prefix = if matches!(fault, Fault::WeakTag) {
        "W/"
    } else {
        ""
    };
    let framing = match fault {
        Fault::DelayedEnd(_) | Fault::HoldEnd => "Transfer-Encoding: chunked".to_owned(),
        _ => format!("Content-Length: {}", span.len()),
    };
    let head = format!(
        "HTTP/1.1 {status}\r\nConnection: close\r\nETag: {prefix}\"v{version}\"\r\n{bounds}{framing}\r\n\r\n"
    );
    socket.write_all(head.as_bytes()).await?;
    let short = |n: usize| n.min(span.len().saturating_sub(1));
    let count = match fault {
        Fault::ShortOnce(n) | Fault::StallOnce(n) if first_data => short(n),
        Fault::ShortAlways(n) => short(n),
        // One probe precedes the two interrupted attempts.
        Fault::Cuts(cuts) if (1..=2).contains(&index) => short(cuts[index - 1]),
        _ => span.len(),
    };
    let mut payload = (span.start..span.start + count).map(byte);
    let mut local = None;
    while payload.len() > 0 {
        let block: Vec<_> = payload.by_ref().take(65536).collect();
        if let Some(rate) = rate {
            // Reserve one block at a time on an absolute timeline to avoid
            // accumulating timer rounding error. Allow up to 2 ms of timer jitter.
            let reserve = |next: &mut Option<Instant>, bytes_per_sec: usize| {
                let now = Instant::now();
                let start = next.unwrap_or(now).max(now - Duration::from_millis(2));
                let deadline =
                    start + Duration::from_secs_f64(block.len() as f64 / bytes_per_sec as f64);
                *next = Some(deadline);
                deadline
            };
            let deadline = match rate {
                Rate::PerConnection(bps) => reserve(&mut local, bps),
                Rate::Aggregate(bps) => reserve(&mut connection.0.lock().unwrap().next, bps),
            };
            sleep_until(deadline).await;
        }
        if matches!(fault, Fault::DelayedEnd(_) | Fault::HoldEnd) {
            socket
                .write_all(format!("{:x}\r\n", block.len()).as_bytes())
                .await?;
        }
        let mut rest = block.as_slice();
        while !rest.is_empty() {
            let n = socket.write(rest).await?;
            if n == 0 {
                return Err(io::ErrorKind::WriteZero.into());
            }
            log.lock().unwrap()[index].sent += n;
            rest = &rest[n..];
        }
        if matches!(fault, Fault::DelayedEnd(_) | Fault::HoldEnd) {
            socket.write_all(b"\r\n").await?;
        }
    }
    if first_data && matches!(fault, Fault::StallOnce(_)) {
        std::future::pending::<()>().await;
    }
    if matches!(fault, Fault::DelayedEnd(_) | Fault::HoldEnd) {
        if let Fault::DelayedEnd(delay) = fault {
            sleep(delay).await;
        } else {
            gate.release.notified().await;
        }
        socket.write_all(b"0\r\n\r\n").await?;
    }
    socket.shutdown().await
}
