use std::{borrow::Cow, cmp::Reverse};

use super::display::{
    bytes, clean, duration, identity, listen, percent, progress, speed, storage, task_detail,
    timestamp, uptime,
};
use super::{
    AccelerationEstimate, Data, DatabaseState, DecisionReason, DomainView, I18n, Page, ServiceRow,
    Snapshot, State, TaskRecord, entry, error, method, mode, outcome, reason,
};
use crate::stats::model::{ActiveTask, ErrorKind, Method, Outcome};

pub(super) enum Item<'a> {
    Active(u32, Cow<'a, ActiveTask>),
    Task(Cow<'a, TaskRecord>),
    Domain(Cow<'a, DomainView>),
    Reason(DecisionReason, u64),
    Instance(Cow<'a, Snapshot>),
    Service(Cow<'a, ServiceRow>),
    Measurement(Measurement),
}

pub(super) struct Rows<'a> {
    pub items: Vec<Item<'a>>,
    pub sort: Option<&'static str>,
    pub filter: Option<&'static str>,
    pub filter_active: bool,
}

impl<'a> Rows<'a> {
    pub fn new(state: &State, data: &'a Data) -> Self {
        let (sorts, filters): (&[&str], &[&str]) = match state.page() {
            Page::Active => (
                &["tui.sort.instance", "tui.sort.speed", "tui.sort.delivered"],
                &[
                    "tui.filter.all",
                    "task.method.segmented",
                    "task.method.stream",
                    "tui.filter.tunnels",
                ],
            ),
            Page::History => (
                &[
                    "tui.sort.newest",
                    "tui.sort.oldest",
                    "tui.sort.largest",
                    "tui.sort.fastest",
                ],
                &[
                    "tui.filter.all",
                    "task.outcome.completed",
                    "task.outcome.failed",
                    "task.outcome.cancelled",
                    "task.method.segmented",
                ],
            ),
            Page::Errors => (
                &[
                    "tui.sort.newest",
                    "tui.sort.oldest",
                    "tui.sort.largest",
                    "tui.sort.fastest",
                ],
                &[
                    "tui.filter.all",
                    "task.error.timeout",
                    "task.error.connection",
                    "task.error.tls",
                    "task.error.http",
                    "tui.filter.rate_limit",
                    "task.error.segment",
                    "task.error.statistics",
                    "tui.filter.other",
                ],
            ),
            Page::Domains => (
                &[
                    "tui.sort.download",
                    "tui.sort.upload",
                    "tui.sort.requests",
                    "tui.sort.retries",
                    "tui.sort.name",
                ],
                &[
                    "tui.filter.all",
                    "tui.filter.with_limits",
                    "tui.filter.with_retries",
                ],
            ),
            Page::Acceleration => (&["tui.sort.count", "tui.sort.name"], &["tui.filter.all"]),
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
                        .map(|active| Item::Active(snapshot.pid, Cow::Borrowed(active)))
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
                .map(|value| Item::Task(Cow::Borrowed(value)))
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
                .map(|value| Item::Task(Cow::Borrowed(value)))
                .collect(),
            Page::Domains => data
                .domains
                .iter()
                .filter(|domain| match filter {
                    1 => domain.rate_limits > 0,
                    2 => domain.retries > 0,
                    _ => true,
                })
                .map(|value| Item::Domain(Cow::Borrowed(value)))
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
                .map(|value| Item::Instance(Cow::Borrowed(value)))
                .chain(
                    data.service
                        .iter()
                        .map(|row| Item::Service(Cow::Borrowed(row))),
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
                (Reverse(value(*x)), reason(I18n::default(), *a))
                    .cmp(&(Reverse(value(*y)), reason(I18n::default(), *b)))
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
            sort: sorts.get(sort).map(|key| state.i18n.text(key)),
            filter: filters.get(filter).map(|key| state.i18n.text(key)),
            filter_active: filter != 0,
        }
    }
}

impl Item<'_> {
    pub fn snapshot(&self) -> Item<'static> {
        match self {
            Self::Active(pid, active) => Item::Active(*pid, Cow::Owned(active.as_ref().clone())),
            Self::Task(task) => Item::Task(Cow::Owned(task.as_ref().clone())),
            Self::Domain(domain) => Item::Domain(Cow::Owned(domain.as_ref().clone())),
            Self::Reason(why, count) => Item::Reason(*why, *count),
            Self::Instance(snapshot) => Item::Instance(Cow::Owned(snapshot.as_ref().clone())),
            Self::Service(row) => Item::Service(Cow::Owned(row.as_ref().clone())),
            Self::Measurement(row) => Item::Measurement(*row),
        }
    }

    fn matches(&self, query: &str) -> bool {
        // Search the original data and English row labels in every language.
        let i18n = I18n::default();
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
                    .is_some_and(|why| contains(reason(i18n, why)))
        };
        match self {
            Self::Active(_, active) => task_matches(&active.task) || contains("Running"),
            Self::Task(task) => task_matches(task) || contains(outcome(i18n, task.outcome)),
            Self::Domain(domain) => contains(&domain.domain),
            Self::Reason(why, _) => contains(reason(i18n, *why)),
            Self::Instance(item) => contains(&format!(
                "{:?} {} {} {:?}",
                item.entry,
                item.pid,
                listen(i18n, item),
                item.mode
            )),
            Self::Service(row) => {
                let (name, value) = row.render(i18n);
                contains(name) || contains(&value)
            }
            Self::Measurement(row) => {
                let (name, value) = row.render(i18n);
                contains(name) || contains(&value)
            }
        }
    }

    pub fn cells(&self, i18n: I18n, count: usize, wide_progress: bool, page: Page) -> Vec<String> {
        match self {
            Self::Active(_, active) => {
                let task = &active.task;
                let mut cells = vec![
                    identity(i18n, task),
                    speed(active.bytes_per_sec),
                    progress(task, wide_progress),
                    method(i18n, task.method).into(),
                ];
                if count > 4 {
                    cells.extend([
                        format!(
                            "{} · {}/{}",
                            task.observation.segments,
                            task.observation.current_concurrency,
                            task.observation.peak_concurrency
                        ),
                        duration(task.elapsed_millis),
                        i18n.text("tui.task.running").into(),
                    ]);
                }
                cells
            }
            Self::Task(task) => {
                let status = if page == Page::Errors {
                    task.error
                        .map_or_else(|| outcome(i18n, task.outcome), |kind| error(i18n, kind))
                } else {
                    outcome(i18n, task.outcome)
                };
                let show = |value| {
                    if task.detailed {
                        value
                    } else {
                        i18n.text("tui.value.unavailable").into()
                    }
                };
                let mut cells = vec![
                    identity(i18n, task),
                    status.into(),
                    show(bytes(task.delivered_bytes)),
                ];
                if count > 3 {
                    cells.extend([
                        timestamp(task.ended_at, true),
                        show(duration(task.elapsed_millis)),
                        show(speed(task.average_bytes_per_sec)),
                        method(i18n, task.method).into(),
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
                percent(i18n, domain.accelerated_downloads, domain.downloads),
                percent(i18n, domain.retries, domain.requests),
                domain.rate_limits.to_string(),
            ],
            Self::Reason(why, count) => vec![reason(i18n, *why).into(), count.to_string()],
            Self::Instance(snapshot) => vec![
                message!(
                    i18n,
                    "tui.service.instance",
                    entry = entry(i18n, snapshot.entry),
                    pid = snapshot.pid
                ),
                message!(
                    i18n,
                    "tui.service.instance_status",
                    address = listen(i18n, snapshot),
                    mode = mode(i18n, snapshot.mode),
                    uptime = uptime(snapshot.uptime_secs)
                ),
            ],
            Self::Service(row) => {
                let (name, value) = row.render(i18n);
                vec![name.into(), clean(&value)]
            }
            Self::Measurement(row) => {
                let (name, value) = row.render(i18n);
                vec![name.into(), value]
            }
        }
    }

    pub fn detail(&self, i18n: I18n) -> Vec<String> {
        match self {
            Self::Active(pid, active) => {
                let mut lines = task_detail(i18n, &active.task);
                lines.insert(
                    1,
                    message!(
                        i18n,
                        "tui.task.detail.active",
                        pid = pid,
                        task = active.id,
                        speed = speed(active.bytes_per_sec)
                    ),
                );
                lines.insert(2, progress(&active.task, true));
                lines
            }
            Self::Task(task) if !task.detailed => vec![
                message!(
                    i18n,
                    "tui.task.detail.summary",
                    entry = entry(i18n, task.entry),
                    method = method(i18n, task.method),
                    outcome = outcome(i18n, task.outcome)
                ),
                message!(
                    i18n,
                    "tui.task.detail.times",
                    start = timestamp(task.started_at, false),
                    end = timestamp(task.ended_at, false)
                ),
                message!(
                    i18n,
                    "tui.task.detail.error",
                    error = task.error.map_or("—", |kind| error(i18n, kind))
                ),
                i18n.text("tui.task.detail.unavailable").into(),
            ],
            Self::Task(task) => {
                let mut lines = task_detail(i18n, task);
                lines.insert(
                    1,
                    message!(
                        i18n,
                        "tui.task.detail.ended",
                        outcome = outcome(i18n, task.outcome),
                        time = timestamp(task.ended_at, false)
                    ),
                );
                lines
            }
            Self::Domain(domain) => vec![
                clean(&domain.domain),
                message!(
                    i18n,
                    "tui.domain.detail.traffic",
                    download = bytes(domain.download_bytes),
                    upload = bytes(domain.upload_bytes)
                ),
                message!(
                    i18n,
                    "tui.domain.detail.requests",
                    requests = domain.requests,
                    downloads = domain.downloads
                ),
                message!(
                    i18n,
                    "tui.domain.detail.accelerated",
                    count = domain.accelerated_downloads,
                    share = percent(i18n, domain.accelerated_downloads, domain.downloads)
                ),
                message!(
                    i18n,
                    "tui.domain.detail.retries",
                    count = domain.retries,
                    share = percent(i18n, domain.retries, domain.requests),
                    limits = domain.rate_limits
                ),
            ],
            Self::Reason(why, count) => {
                vec![
                    reason(i18n, *why).into(),
                    message!(i18n, "tui.acceleration.detail.count", count = count),
                ]
            }
            Self::Instance(item) => vec![
                message!(
                    i18n,
                    "tui.service.detail.instance",
                    entry = entry(i18n, item.entry),
                    pid = item.pid,
                    address = listen(i18n, item)
                ),
                message!(
                    i18n,
                    "tui.service.detail.running",
                    uptime = uptime(item.uptime_secs),
                    time = timestamp(item.started_at, false)
                ),
                message!(
                    i18n,
                    "tui.service.detail.storage",
                    mode = mode(i18n, item.mode),
                    storage = storage(i18n, item.storage)
                ),
                message!(
                    i18n,
                    "tui.service.detail.peak",
                    download = speed(item.peak_download_bytes_per_sec),
                    upload = speed(item.peak_upload_bytes_per_sec)
                ),
                message!(
                    i18n,
                    "tui.live.activity",
                    tasks = item.active_tasks,
                    connections = item.active_connections,
                    tunnels = item.active_tunnels
                ),
            ],
            _ => self.cells(i18n, usize::MAX, true, Page::Overview),
        }
    }
}

impl ServiceRow {
    fn render(&self, i18n: I18n) -> (&'static str, String) {
        match self {
            Self::Version => (
                i18n.text("tui.service.version"),
                env!("CARGO_PKG_VERSION").into(),
            ),
            Self::Mode(value) => (
                i18n.text("tui.service.configured_mode"),
                mode(i18n, *value).into(),
            ),
            Self::Database { state, size } => {
                let state = i18n.text(match state {
                    DatabaseState::Ready => "tui.service.database.ready",
                    DatabaseState::Absent => "tui.service.database.absent",
                    DatabaseState::Unavailable => "tui.service.database.unavailable",
                });
                (
                    i18n.text("tui.service.database"),
                    format!("{state} · {size}"),
                )
            }
            Self::Sampling { sample, flush } => (
                i18n.text("tui.service.sampling"),
                message!(
                    i18n,
                    "tui.service.sampling_interval",
                    sample = sample,
                    flush = flush
                ),
            ),
            Self::Diagnostic(diagnostic) => diagnostic.render(i18n),
        }
    }
}

#[derive(Clone, Copy)]
pub(super) enum Measurement {
    Bytes {
        segmented: u64,
        stream: u64,
    },
    Tasks {
        completed: u64,
        total: u64,
    },
    Extra {
        probe: u64,
        retry: u64,
        discarded: u64,
    },
    Concurrency(Option<u64>),
    Benefit(Option<AccelerationEstimate>),
    Rates(Option<AccelerationEstimate>),
}

impl Measurement {
    fn render(self, i18n: I18n) -> (&'static str, String) {
        let na = i18n.text("tui.value.unavailable");
        match self {
            Self::Bytes { segmented, stream } => (
                i18n.text("tui.acceleration.bytes"),
                format!(
                    "{} ({})  /  {}",
                    bytes(segmented),
                    percent(i18n, segmented, segmented.saturating_add(stream)),
                    bytes(stream)
                ),
            ),
            Self::Tasks { completed, total } => (
                i18n.text("tui.acceleration.tasks"),
                format!(
                    "{completed} / {total}  ({})",
                    percent(i18n, completed, total)
                ),
            ),
            Self::Extra {
                probe,
                retry,
                discarded,
            } => (
                i18n.text("tui.acceleration.extra"),
                message!(
                    i18n,
                    "tui.acceleration.extra_traffic",
                    probe = bytes(probe),
                    retry = bytes(retry),
                    discarded = bytes(discarded)
                ),
            ),
            Self::Concurrency(peak) => (
                i18n.text("tui.acceleration.concurrency"),
                peak.map_or_else(|| na.into(), |value| value.to_string()),
            ),
            Self::Benefit(estimate) => (
                i18n.text("tui.acceleration.benefit"),
                estimate.map_or_else(
                    || i18n.text("tui.acceleration.no_baseline").into(),
                    |value| {
                        message!(
                            i18n,
                            "tui.acceleration.estimated",
                            speedup = format_args!("{:.2}", value.speedup),
                            saved = format_args!("{:+.1}", value.saved_seconds),
                            samples = value.samples
                        )
                    },
                ),
            ),
            Self::Rates(estimate) => (
                i18n.text("tui.acceleration.rates"),
                estimate.map_or_else(
                    || na.into(),
                    |value| {
                        message!(
                            i18n,
                            "tui.acceleration.measured",
                            baseline = speed(value.baseline_bytes_per_sec),
                            parallel = speed(value.actual_bytes_per_sec)
                        )
                    },
                ),
            ),
        }
    }
}

fn acceleration(data: &Data) -> Vec<Item<'static>> {
    let a = &data.acceleration;
    let estimate = a
        .estimate
        .filter(|value| value.samples > 0 && value.baseline_bytes_per_sec > 0);
    [
        Measurement::Bytes {
            segmented: a.segmented_bytes,
            stream: a.stream_bytes,
        },
        Measurement::Tasks {
            completed: a.completed_segmented_tasks,
            total: a.segmented_tasks,
        },
        Measurement::Extra {
            probe: a.probe_bytes,
            retry: a.retry_bytes,
            discarded: a.discarded_segment_bytes,
        },
        Measurement::Concurrency(a.peak_concurrency),
        Measurement::Benefit(estimate),
        Measurement::Rates(estimate),
    ]
    .into_iter()
    .map(Item::Measurement)
    .collect()
}
