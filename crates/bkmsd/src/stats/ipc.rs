use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio::time::timeout;

use super::model::Snapshot;

#[cfg(unix)]
#[path = "ipc/unix.rs"]
mod transport;
#[cfg(windows)]
#[path = "ipc/windows.rs"]
mod transport;

const REGISTRY_SUFFIX: &str = ".bkmsd-ipc";
const ID_LENGTH: usize = 24;
const MAGIC: [u8; 4] = *b"BKST";
const VERSION: u8 = 1;
const HEADER_LENGTH: usize = 10;
const REQUEST: u8 = 0;
const OK: u8 = 1;
const INCOMPATIBLE: u8 = 2;
const INVALID: u8 = 3;
const TOO_LARGE: u8 = 4;
const MAX_RESPONSE: usize = 1024 * 1024;
const MAX_CONNECTIONS: usize = 16;
const DEADLINE: Duration = Duration::from_secs(2);

static SERVING: AtomicBool = AtomicBool::new(false);

struct Registration {
    endpoint: transport::Endpoint,
    path: Option<PathBuf>,
    // Keep the lock until after both names are removed by Drop.
    _lease: File,
}

impl Drop for Registration {
    fn drop(&mut self) {
        let _ = self.endpoint.remove();
        if let Some(path) = &self.path {
            let _ = fs::remove_file(path);
        }
    }
}

struct Serving;

impl Drop for Serving {
    fn drop(&mut self) {
        SERVING.store(false, Ordering::Release);
    }
}

pub async fn serve(
    root: &Path,
    stopping: &mut watch::Receiver<bool>,
    snapshot: impl Fn() -> Snapshot + Send + Sync + 'static,
) -> anyhow::Result<()> {
    serve_with_publisher(root, stopping, snapshot, publish).await
}

fn publish(temporary: tempfile::TempPath, path: &Path) -> io::Result<()> {
    temporary
        .persist_noclobber(path)
        .map_err(|error| error.error)
}

async fn serve_with_publisher(
    root: &Path,
    stopping: &mut watch::Receiver<bool>,
    snapshot: impl Fn() -> Snapshot + Send + Sync + 'static,
    publish: impl FnOnce(tempfile::TempPath, &Path) -> io::Result<()> + Send + 'static,
) -> anyhow::Result<()> {
    anyhow::ensure!(root.is_absolute(), "stats IPC root must be absolute");
    anyhow::ensure!(
        !SERVING.swap(true, Ordering::AcqRel),
        "stats IPC is already running in this process"
    );
    let _serving = Serving;
    let root = tokio::fs::canonicalize(root).await?;
    let (root, temporary, id) = tokio::task::spawn_blocking(move || -> io::Result<_> {
        let temporary = tempfile::Builder::new()
            .prefix(".ipc-")
            .rand_bytes(ID_LENGTH)
            .tempfile_in(&root)?;
        temporary.as_file().try_lock()?;
        let id = temporary
            .path()
            .file_name()
            .and_then(|name| name.to_str())
            .and_then(|name| name.strip_prefix(".ipc-"))
            .expect("ASCII registry name")
            .to_owned();
        Ok((root, temporary, id))
    })
    .await??;
    if *stopping.borrow() || stopping.has_changed().is_err() {
        return Ok(());
    }
    let endpoint = transport::Endpoint::new(&root, &id);
    let path = root.join(format!("{id}{REGISTRY_SUFFIX}"));
    let mut listener = endpoint.listen()?;
    let _registration = tokio::task::spawn_blocking(move || -> io::Result<_> {
        let (file, temporary_path) = temporary.into_parts();
        let mut registration = Registration {
            endpoint,
            path: None,
            _lease: file,
        };
        publish(temporary_path, &path)?;
        registration.path = Some(path);
        Ok(registration)
    })
    .await??;

    let snapshot = Arc::new(snapshot);
    let mut connections = JoinSet::new();
    tokio::select! {
        biased;
        _ = stopping.wait_for(|&stop| stop) => Ok(()),
        result = async {
            loop {
                while connections.try_join_next().is_some() {}
                if connections.len() >= MAX_CONNECTIONS {
                    let _ = connections.join_next().await;
                }
                if let Some(stream) = listener.accept().await? {
                    connections.spawn(timeout(DEADLINE, respond(stream, snapshot.clone())));
                }
            }
        } => result,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DiscoveryIssue {
    Incompatible,
    Invalid,
    TooLarge,
    TimedOut,
    Unavailable(io::ErrorKind),
}

impl From<io::Error> for DiscoveryIssue {
    fn from(error: io::Error) -> Self {
        Self::Unavailable(error.kind())
    }
}

impl DiscoveryIssue {
    pub fn label(&self) -> &'static str {
        match self {
            Self::Incompatible => "incompatible protocol",
            Self::Invalid => "invalid response",
            Self::TooLarge => "response exceeded size limit",
            Self::TimedOut => "monitor timed out",
            Self::Unavailable(_) => "monitor unavailable",
        }
    }
}

#[derive(Default)]
pub struct Discovery {
    pub snapshots: Vec<Snapshot>,
    pub issues: Vec<DiscoveryIssue>,
}

type QueryResult = Result<Option<Snapshot>, DiscoveryIssue>;

#[allow(dead_code, reason = "Snapshot-only discovery API")]
pub async fn discover(root: &Path) -> Vec<Snapshot> {
    discover_with_diagnostics(root).await.snapshots
}

pub async fn discover_with_diagnostics(root: &Path) -> Discovery {
    scan(root, true).await
}

pub async fn discover_read_only(root: &Path) -> Discovery {
    scan(root, false).await
}

async fn scan(root: &Path, clean: bool) -> Discovery {
    let mut discovery = Discovery::default();
    if !root.is_absolute() {
        discovery.issues.push(DiscoveryIssue::Invalid);
        return discovery;
    }
    let root = match timeout(DEADLINE, tokio::fs::canonicalize(root)).await {
        Ok(Ok(root)) => root,
        Ok(Err(error)) => {
            discovery.issues.push(error.into());
            return discovery;
        }
        Err(_) => {
            discovery.issues.push(DiscoveryIssue::TimedOut);
            return discovery;
        }
    };
    let deadline = tokio::time::Instant::now() + DEADLINE;
    let mut entries = match tokio::time::timeout_at(deadline, tokio::fs::read_dir(&root)).await {
        Ok(Ok(entries)) => entries,
        Ok(Err(error)) => {
            discovery.issues.push(error.into());
            return discovery;
        }
        Err(_) => {
            discovery.issues.push(DiscoveryIssue::TimedOut);
            return discovery;
        }
    };
    let mut queries = JoinSet::new();
    loop {
        if queries.len() >= MAX_CONNECTIONS {
            collect_query(&mut discovery, queries.join_next().await);
        }
        let entry = match tokio::time::timeout_at(deadline, entries.next_entry()).await {
            Ok(Ok(Some(entry))) => entry,
            Ok(Ok(None)) => break,
            Ok(Err(error)) => {
                discovery.issues.push(error.into());
                break;
            }
            Err(_) => {
                discovery.issues.push(DiscoveryIssue::TimedOut);
                break;
            }
        };
        let name = entry.file_name();
        let Some(id) = name.to_str().and_then(registry_id) else {
            continue;
        };
        let endpoint = transport::Endpoint::new(&root, id);
        queries.spawn(async move {
            timeout(DEADLINE, query_entry(entry, endpoint, clean))
                .await
                .map_err(|_| DiscoveryIssue::TimedOut)?
        });
    }
    while let Some(result) = queries.join_next().await {
        collect_query(&mut discovery, Some(result));
    }
    discovery
}

fn collect_query(
    discovery: &mut Discovery,
    result: Option<Result<QueryResult, tokio::task::JoinError>>,
) {
    match result {
        Some(Ok(Ok(Some(snapshot)))) => discovery.snapshots.push(snapshot),
        Some(Ok(Err(issue))) => discovery.issues.push(issue),
        Some(Err(_)) => discovery.issues.push(DiscoveryIssue::Invalid),
        _ => {}
    }
}

fn registry_id(name: &str) -> Option<&str> {
    let id = name.strip_suffix(REGISTRY_SUFFIX)?;
    (id.len() == ID_LENGTH && id.bytes().all(|byte| byte.is_ascii_alphanumeric())).then_some(id)
}

async fn query_entry(
    entry: tokio::fs::DirEntry,
    endpoint: transport::Endpoint,
    clean: bool,
) -> QueryResult {
    if !entry.file_type().await?.is_file() {
        return Err(DiscoveryIssue::Invalid);
    }
    static FILE_OPERATIONS: tokio::sync::Semaphore =
        tokio::sync::Semaphore::const_new(MAX_CONNECTIONS);
    let credit = FILE_OPERATIONS
        .try_acquire()
        .map_err(|_| DiscoveryIssue::Unavailable(io::ErrorKind::WouldBlock))?;
    let path = entry.path();
    let registration_path = path.clone();
    let endpoint = tokio::task::spawn_blocking(move || {
        let _credit = credit;
        let lease = match OpenOptions::new().read(true).write(true).open(&path) {
            Ok(lease) => lease,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        match lease.try_lock() {
            Ok(()) => {
                if !clean {
                    return Ok(None);
                }
                endpoint.remove()?;
                if let Err(error) = fs::remove_file(&path)
                    && error.kind() != io::ErrorKind::NotFound
                {
                    return Err(error);
                }
                Ok(None)
            }
            Err(TryLockError::WouldBlock) => Ok(Some(endpoint)),
            Err(TryLockError::Error(error)) => Err(error),
        }
    })
    .await
    .map_err(|_| DiscoveryIssue::Invalid)??;
    match endpoint {
        Some(endpoint) => match endpoint.connect().await {
            Ok(stream) => request(stream).await.map(Some),
            Err(_) if matches!(tokio::fs::symlink_metadata(registration_path).await, Err(error) if error.kind() == io::ErrorKind::NotFound) => {
                Ok(None)
            }
            Err(error) => Err(error.into()),
        },
        None => Ok(None),
    }
}

fn header(kind: u8, length: usize) -> [u8; HEADER_LENGTH] {
    let mut header = [0; HEADER_LENGTH];
    header[..4].copy_from_slice(&MAGIC);
    header[4] = VERSION;
    header[5] = kind;
    header[6..].copy_from_slice(&(length as u32).to_be_bytes());
    header
}

async fn read_header(stream: &mut (impl AsyncRead + Unpin)) -> io::Result<[u8; HEADER_LENGTH]> {
    let mut header = [0; HEADER_LENGTH];
    stream.read_exact(&mut header).await?;
    Ok(header)
}

fn body_length(header: &[u8; HEADER_LENGTH]) -> usize {
    u32::from_be_bytes(header[6..].try_into().unwrap()) as usize
}

async fn respond<T: serde::Serialize>(
    mut stream: impl AsyncRead + AsyncWrite + Unpin,
    snapshot: Arc<impl Fn() -> T>,
) -> io::Result<()> {
    let request = read_header(&mut stream).await?;
    let mut body = ResponseBody(Vec::new());
    let kind = if request[..4] != MAGIC || request[5] != REQUEST {
        INVALID
    } else if request[4] != VERSION {
        INCOMPATIBLE
    } else if body_length(&request) != 0 {
        TOO_LARGE
    } else {
        match serde_json::to_writer(&mut body, &snapshot()) {
            Ok(()) => OK,
            Err(error) if error.io_error_kind() == Some(io::ErrorKind::WriteZero) => TOO_LARGE,
            Err(_) => INVALID,
        }
    };
    if kind != OK {
        body.0.clear();
    }
    stream.write_all(&header(kind, body.0.len())).await?;
    stream.write_all(&body.0).await?;
    // Let the client read the full reply before closing a Windows pipe.
    let _ = stream.read_u8().await;
    Ok(())
}

struct ResponseBody(Vec<u8>);

impl Write for ResponseBody {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > MAX_RESPONSE - self.0.len() {
            return Err(io::ErrorKind::WriteZero.into());
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

async fn request(
    mut stream: impl AsyncRead + AsyncWrite + Unpin,
) -> Result<Snapshot, DiscoveryIssue> {
    stream.write_all(&header(REQUEST, 0)).await?;
    let response = read_header(&mut stream).await?;
    if response[..4] != MAGIC {
        return Err(DiscoveryIssue::Invalid);
    }
    if response[4] != VERSION || response[5] == INCOMPATIBLE {
        return Err(DiscoveryIssue::Incompatible);
    }
    let length = body_length(&response);
    if length > MAX_RESPONSE || response[5] == TOO_LARGE {
        return Err(DiscoveryIssue::TooLarge);
    }
    if response[5] != OK {
        return Err(DiscoveryIssue::Invalid);
    }
    let mut body = vec![0; length];
    stream.read_exact(&mut body).await?;
    serde_json::from_slice(&body).map_err(|_| DiscoveryIssue::Invalid)
}

#[cfg(test)]
#[path = "ipc/tests.rs"]
mod tests;
