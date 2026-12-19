use bkmsd_core::Observation;
use clap::ValueEnum;
use serde::{Deserialize, Serialize};
use std::time::{SystemTime, UNIX_EPOCH};

pub const VERSION: u32 = 1;

macro_rules! metrics {
    ($($field:ident),+ $(,)?) => {
        #[derive(Clone, Copy, Debug, Default, Deserialize, Serialize)]
        #[serde(default)]
        pub struct Metrics {
            $(pub $field: u64,)+
        }

        impl Metrics {
            pub fn add_assign(&mut self, other: Self) {
                $(self.$field = self.$field.saturating_add(other.$field);)+
            }

            pub fn since(self, before: Self) -> Self {
                Self { $($field: self.$field.saturating_sub(before.$field),)+ }
            }

            pub fn is_empty(self) -> bool {
                $(self.$field == 0)&&+
            }
        }
    };
}

metrics!(
    upstream_bytes,
    upstream_upload_bytes,
    client_received_bytes,
    client_sent_bytes,
    file_written_bytes,
    stream_bytes,
    segment_bytes,
    probe_bytes,
    retry_bytes,
    discarded_segment_bytes,
    tunnel_download_bytes,
    tunnel_upload_bytes,
    cache_hit_bytes,
    cache_write_bytes,
    shared_bytes,
    requests,
    logical_requests,
    segment_requests,
    probe_requests,
    retry_requests,
    rate_limits,
    started_tasks,
    completed_tasks,
    failed_tasks,
    cancelled_tasks,
    accelerated_tasks,
    tunnels,
    errors,
    dropped_records,
);

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize, ValueEnum)]
#[serde(rename_all = "snake_case")]
pub enum Mode {
    Off,
    #[default]
    Basic,
    Detailed,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Entry {
    Forward,
    Https,
    #[default]
    Serve,
    Download,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize, ValueEnum)]
#[serde(rename_all = "snake_case")]
pub enum Method {
    #[default]
    Pending,
    Stream,
    Segmented,
    Shared,
    Cache,
    Tunnel,
    TlsConnect,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize, ValueEnum)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    #[default]
    Active,
    Completed,
    Failed,
    Cancelled,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorKind {
    Timeout,
    Connection,
    Tls,
    Http,
    RateLimit,
    Segment,
    Io,
    InvalidRequest,
    Statistics,
}

impl std::fmt::Display for ErrorKind {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(out, "{self:?}")
    }
}

impl std::error::Error for ErrorKind {}

impl ErrorKind {
    pub fn response(status: http::StatusCode) -> Option<Self> {
        match status.as_u16() {
            429 | 503 => Some(Self::RateLimit),
            504 => Some(Self::Timeout),
            400..=599 => Some(Self::Http),
            _ => None,
        }
    }

    pub fn classify(error: &anyhow::Error, fallback: Self) -> Self {
        if let Some(kind) = error.downcast_ref::<Self>() {
            return *kind;
        }
        let mut fallback = fallback;
        for cause in error.chain() {
            if let Some(kind) = cause.downcast_ref::<Self>() {
                return *kind;
            }
            if cause.is::<tokio::time::error::Elapsed>() {
                return Self::Timeout;
            }
            if cause.is::<tokio_rustls::rustls::Error>() {
                return Self::Tls;
            }
            if let Some(error) = cause.downcast_ref::<std::io::Error>() {
                if has_tls_payload(error) {
                    return Self::Tls;
                }
                use std::io::ErrorKind::*;
                match error.kind() {
                    TimedOut => return Self::Timeout,
                    ConnectionRefused | ConnectionReset | ConnectionAborted | NotConnected => {
                        fallback = Self::Connection;
                    }
                    _ => {}
                }
            }
            if let Some(error) = cause.downcast_ref::<hyper_util::client::legacy::Error>()
                && error.is_connect()
            {
                fallback = Self::Connection;
            }
        }
        fallback
    }
}

fn has_tls_payload(mut error: &std::io::Error) -> bool {
    while let Some(inner) = error.get_ref() {
        if inner.is::<tokio_rustls::rustls::Error>() {
            return true;
        }
        match inner.downcast_ref() {
            Some(nested) => error = nested,
            None => return false,
        }
    }
    false
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default)]
pub struct TaskRecord {
    pub started_at: i64,
    pub started_at_millis: i64,
    pub ended_at: i64,
    pub domain: Option<String>,
    pub filename: Option<String>,
    pub entry: Entry,
    pub method: Method,
    pub outcome: Outcome,
    pub error: Option<ErrorKind>,
    pub download: bool,
    pub detailed: bool,
    pub size_bytes: Option<u64>,
    pub object_bytes: Option<u64>,
    pub delivered_bytes: u64,
    pub extra_bytes: u64,
    pub resumed_bytes: u64,
    pub elapsed_millis: u64,
    pub average_bytes_per_sec: u64,
    pub peak_bytes_per_sec: u64,
    pub upstream_bytes: u64,
    pub upload_bytes: u64,
    pub retries: u64,
    pub rate_limits: u64,
    pub observation: Observation,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Speed {
    pub at: i64,
    pub download_bytes_per_sec: u64,
    pub upload_bytes_per_sec: u64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ActiveTask {
    pub id: u64,
    pub task: TaskRecord,
    pub bytes_per_sec: u64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Snapshot {
    pub schema_version: u32,
    pub pid: u32,
    pub entry: Entry,
    pub listen: Option<std::net::SocketAddr>,
    pub started_at: i64,
    pub uptime_secs: u64,
    pub mode: Mode,
    pub metrics: Metrics,
    pub active_tasks: u64,
    pub active_connections: u64,
    pub active_tunnels: u64,
    pub speed: Speed,
    pub peak_download_bytes_per_sec: u64,
    pub peak_upload_bytes_per_sec: u64,
    pub trend: Vec<Speed>,
    pub active: Vec<ActiveTask>,
    pub storage: StorageState,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum StorageState {
    #[default]
    Starting,
    Ready,
    Unavailable,
    Disabled,
}

pub fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

pub fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

pub fn per_second(bytes: u64, seconds: f64) -> u64 {
    (bytes as f64 / seconds.max(0.001)) as u64
}
