use std::{borrow::Cow, cmp::Reverse};

use super::display::{
    bytes, clean, duration, identity, listen, percent, progress, reason, speed, task_detail,
    timestamp, uptime,
};
use super::{Data, DecisionReason, DomainView, Page, Snapshot, State, TaskRecord};
use crate::stats::model::{ActiveTask, ErrorKind, Method, Outcome};

pub(super) enum Item<'a> {
    Active(u32, &'a ActiveTask),
    Task(&'a TaskRecord),
    Domain(&'a DomainView),
    Reason(DecisionReason, u64),
    Instance(&'a Snapshot),
    Info(&'a str, Cow<'a, str>),
}

pub(super) struct Rows<'a> {
    pub items: Vec<Item<'a>>,
    pub sort: &'static str,
    pub filter: &'static str,
}

impl<'a> Rows<'a> {
    pub fn new(state: &State, data: &'a Data) -> Self {
        let (sorts, filters): (&[&str], &[&str]) = match state.page() {
            Page::Active => (
                &["Instance / ID", "Speed", "Delivered"],
                &["All", "Segmented", "Stream", "Tunnels"],
            ),
            Page::History => (
                &["Newest", "Oldest", "Largest", "Fastest"],
                &["All", "Completed", "Failed", "Cancelled", "Segmented"],
            ),
            Page::Errors => (
                &["Newest", "Oldest", "Largest", "Fastest"],
                &[
                    "All",
                    "Timeout",
                    "Connection",
                    "TLS",
                    "HTTP",
                    "Rate limit",
                    "Segment",
                    "Statistics",
                    "Other",
                ],
            ),
            Page::Domains => (
                &["Download", "Upload", "Requests", "Retries", "Name"],
                &["All", "With limits", "With retries"],
            ),
            Page::Acceleration => (&["Count", "Name"], &["All"]),
            _ => (&[], &[]),
        };
        let sort = state.sort % sorts.len().max(1);
        let filter = state.filter % filters.len().max(1);
        let mut items: Vec<_> = match state.page() {
            Page::Overview => Vec::new(),
            Page::Active => data
                .live
                .iter()
                .flat_map(|snapshot| {
                    snapshot
                        .active
                        .iter()
                        .filter(move |active| match filter {
                            1 => active.task.method == Method::Segmented,
                            2 => active.task.method == Method::Stream,
                            3 => matches!(active.task.method, Method::Tunnel | Method::TlsConnect),
                            _ => true,
                        })
                        .map(|active| Item::Active(snapshot.pid, active))
                })
                .collect(),
            Page::History => data
                .history
                .iter()
                .filter(|task| match filter {
                    1 => task.outcome == Outcome::Completed,
                    2 => task.outcome == Outcome::Failed,
                    3 => task.outcome == Outcome::Cancelled,
                    4 => task.method == Method::Segmented,
                    _ => true,
                })
                .map(Item::Task)
                .collect(),
            Page::Errors => data
                .errors
                .iter()
                .filter(|task| {
                    filter == 0
                        || filter
                            == match task.error {
                                Some(ErrorKind::Timeout) => 1,
                                Some(ErrorKind::Connection) => 2,
                                Some(ErrorKind::Tls) => 3,
                                Some(ErrorKind::Http) => 4,
                                Some(ErrorKind::RateLimit) => 5,
                                Some(ErrorKind::Segment) => 6,
                                Some(ErrorKind::Statistics) => 7,
                                _ => 8,
                            }
                })
                .map(Item::Task)
                .collect(),
            Page::Domains => data
                .domains
                .iter()
                .filter(|domain| match filter {
                    1 => domain.rate_limits > 0,
                    2 => domain.retries > 0,
                    _ => true,
                })
                .map(Item::Domain)
                .collect(),
            Page::Acceleration => data
                .acceleration
                .reasons
                .iter()
                .map(|&(reason, count)| Item::Reason(reason, count))
                .collect(),
            Page::Service => data
                .live
                .iter()
                .map(Item::Instance)
                .chain(
                    data.service
                        .iter()
                        .map(|(name, value)| Item::Info(name, value.as_str().into())),
                )
                .collect(),
        };
        if !state.query.is_empty() {
            let query = state.query.to_lowercase();
            items.retain(|item| item.matches(&query));
        }
        items.sort_by(|left, right| match (left, right) {
            (Item::Active(pid, a), Item::Active(other, b)) => {
                let value = |task: &ActiveTask| match sort {
                    1 => task.bytes_per_sec,
                    2 => task.task.delivered_bytes,
                    _ => 0,
                };
                (Reverse(value(a)), pid, a.id).cmp(&(Reverse(value(b)), other, b.id))
            }
            (Item::Task(a), Item::Task(b)) => match sort {
                1 => a.ended_at.cmp(&b.ended_at),
                2 => b.delivered_bytes.cmp(&a.delivered_bytes),
                3 => b.average_bytes_per_sec.cmp(&a.average_bytes_per_sec),
                _ => b.ended_at.cmp(&a.ended_at),
            }
            .then_with(|| b.ended_at.cmp(&a.ended_at)),
            (Item::Domain(a), Item::Domain(b)) => {
                let value = |domain: &DomainView| match sort {
                    1 => domain.upload_bytes,
                    2 => domain.requests,
                    3 => domain.retries,
                    4 => 0,
                    _ => domain.download_bytes,
                };
                (Reverse(value(a)), &a.domain).cmp(&(Reverse(value(b)), &b.domain))
            }
            (Item::Reason(a, x), Item::Reason(b, y)) => {
                let value = |n| if sort == 0 { n } else { 0 };
                (Reverse(value(*x)), reason(*a)).cmp(&(Reverse(value(*y)), reason(*b)))
            }
            _ => std::cmp::Ordering::Equal,
        });
        if state.page() == Page::Acceleration {
            let mut summary = acceleration(data);
            if !state.query.is_empty() {
                let query = state.query.to_lowercase();
                summary.retain(|item| item.matches(&query));
            }
            summary.append(&mut items);
            items = summary;
        }
        Self {
            items,
            sort: sorts.get(sort).copied().unwrap_or(""),
            filter: filters.get(filter).copied().unwrap_or(""),
        }
    }
}

impl Item<'_> {
    fn matches(&self, query: &str) -> bool {
        let contains = |value: &str| value.to_lowercase().contains(query);
        let task_matches = |task: &TaskRecord| {
            task.domain.as_deref().is_some_and(contains)
                || task.filename.as_deref().is_some_and(contains)
                || contains(&format!("{:?} {:?}", task.entry, task.method))
                || task
                    .error
                    .is_some_and(|error| contains(&format!("{error:?}")))
                || task
                    .observation
                    .reason
                    .is_some_and(|why| contains(reason(why)))
        };
        match self {
            Self::Active(_, active) => task_matches(&active.task) || contains("Running"),
            Self::Task(task) => task_matches(task) || contains(&format!("{:?}", task.outcome)),
            Self::Domain(domain) => contains(&domain.domain),
            Self::Reason(why, _) => contains(reason(*why)),
            Self::Instance(item) => contains(&format!(
                "{:?} {} {} {:?}",
                item.entry,
                item.pid,
                listen(item),
                item.mode
            )),
            Self::Info(name, value) => contains(name) || contains(value),
        }
    }

    pub fn cells(&self, wide: bool, page: Page) -> Vec<String> {
        match self {
            Self::Active(_, active) => {
                let task = &active.task;
                let mut cells = vec![
                    identity(task),
                    speed(active.bytes_per_sec),
                    progress(task),
                    format!("{:?}", task.method),
                ];
                if wide {
                    cells.extend([
                        format!(
                            "{} · {}/{}",
                            task.observation.segments,
                            task.observation.current_concurrency,
                            task.observation.peak_concurrency
                        ),
                        duration(task.elapsed_millis),
                        "Running".into(),
                    ]);
                }
                cells
            }
            Self::Task(task) => {
                let status = if page == Page::Errors {
                    task.error.map_or_else(
                        || format!("{:?}", task.outcome),
                        |error| format!("{error:?}"),
                    )
                } else {
                    format!("{:?}", task.outcome)
                };
                let show = |value| if task.detailed { value } else { "N/A".into() };
                let mut cells = vec![identity(task), status, show(bytes(task.delivered_bytes))];
                if wide {
                    cells.extend([
                        timestamp(task.ended_at, true),
                        show(duration(task.elapsed_millis)),
                        show(speed(task.average_bytes_per_sec)),
                        format!("{:?}", task.method),
                    ]);
                }
                cells
            }
            Self::Domain(domain) => vec![
                clean(&domain.domain),
                bytes(domain.download_bytes),
                bytes(domain.upload_bytes),
                domain.requests.to_string(),
                domain.downloads.to_string(),
                percent(domain.accelerated_downloads, domain.downloads),
                percent(domain.retries, domain.requests),
                domain.rate_limits.to_string(),
            ],
            Self::Reason(why, count) => vec![reason(*why).into(), count.to_string()],
            Self::Instance(snapshot) => vec![
                format!("{:?} · PID {}", snapshot.entry, snapshot.pid),
                format!(
                    "{} · {:?} stats · {}",
                    listen(snapshot),
                    snapshot.mode,
                    uptime(snapshot.uptime_secs)
                ),
            ],
            Self::Info(name, value) => vec![clean(name), clean(value)],
        }
    }

    pub fn detail(&self) -> Vec<String> {
        match self {
            Self::Active(pid, active) => {
                let mut lines = task_detail(&active.task);
                lines.insert(
                    1,
                    format!(
                        "PID {pid} · task {} · {}",
                        active.id,
                        speed(active.bytes_per_sec)
                    ),
                );
                lines.insert(2, progress(&active.task));
                lines
            }
            Self::Task(task) if !task.detailed => vec![
                format!("{:?} · {:?} · {:?}", task.entry, task.method, task.outcome),
                format!(
                    "Started {} · ended {}",
                    timestamp(task.started_at, false),
                    timestamp(task.ended_at, false)
                ),
                format!("Error {:?}", task.error),
                "Detailed transfer measurements N/A".into(),
            ],
            Self::Task(task) => {
                let mut lines = task_detail(task);
                lines.insert(
                    1,
                    format!(
                        "{:?} · ended {}",
                        task.outcome,
                        timestamp(task.ended_at, false)
                    ),
                );
                lines
            }
            Self::Domain(domain) => vec![
                clean(&domain.domain),
                format!(
                    "Download {}  ·  Upload {}",
                    bytes(domain.download_bytes),
                    bytes(domain.upload_bytes)
                ),
                format!(
                    "Requests {}  ·  Downloads {}",
                    domain.requests, domain.downloads
                ),
                format!(
                    "Accelerated {} ({})",
                    domain.accelerated_downloads,
                    percent(domain.accelerated_downloads, domain.downloads)
                ),
                format!(
                    "Retries {} ({} of requests)  ·  Rate limits {}",
                    domain.retries,
                    percent(domain.retries, domain.requests),
                    domain.rate_limits
                ),
            ],
            Self::Reason(why, count) => {
                vec![reason(*why).into(), format!("{count} recorded decisions")]
            }
            Self::Instance(item) => vec![
                format!("{:?} · PID {} · {}", item.entry, item.pid, listen(item)),
                format!(
                    "Running {} · since {}",
                    uptime(item.uptime_secs),
                    timestamp(item.started_at, false)
                ),
                format!("Statistics {:?} · storage {:?}", item.mode, item.storage),
                format!(
                    "Peak down {} · peak up {}",
                    speed(item.peak_download_bytes_per_sec),
                    speed(item.peak_upload_bytes_per_sec)
                ),
                format!(
                    "{} tasks · {} connections · {} tunnels",
                    item.active_tasks, item.active_connections, item.active_tunnels
                ),
            ],
            Self::Info(name, value) => vec![clean(name), clean(value)],
        }
    }
}

fn acceleration(data: &Data) -> Vec<Item<'static>> {
    let a = &data.acceleration;
    let estimate = a
        .estimate
        .as_ref()
        .filter(|value| value.samples > 0 && value.baseline_bytes_per_sec > 0);
    let share = percent(
        a.segmented_bytes,
        a.segmented_bytes.saturating_add(a.stream_bytes),
    );
    let rows = [
        (
            "Segmented / stream",
            format!(
                "{} ({share})  /  {}",
                bytes(a.segmented_bytes),
                bytes(a.stream_bytes)
            ),
        ),
        (
            "Completed segmented",
            format!(
                "{} / {}  ({})",
                a.completed_segmented_tasks,
                a.segmented_tasks,
                percent(a.completed_segmented_tasks, a.segmented_tasks)
            ),
        ),
        (
            "Extra traffic",
            format!(
                "{} probe · {} retry · {} discarded",
                bytes(a.probe_bytes),
                bytes(a.retry_bytes),
                bytes(a.discarded_segment_bytes)
            ),
        ),
        (
            "Peak concurrency",
            a.peak_concurrency
                .map_or("N/A".into(), |value| value.to_string()),
        ),
        (
            "Estimated benefit",
            estimate.map_or("N/A · no reliable baseline".into(), |value| {
                format!(
                    "{:.2}× · {:+.1}s saved · {} samples",
                    value.speedup, value.saved_seconds, value.samples
                )
            }),
        ),
        (
            "Measured rates",
            estimate.map_or("N/A".into(), |value| {
                format!(
                    "{} baseline · {} parallel",
                    speed(value.baseline_bytes_per_sec),
                    speed(value.actual_bytes_per_sec)
                )
            }),
        ),
    ];
    rows.into_iter()
        .map(|(name, value)| Item::Info(name, value.into()))
        .collect()
}
