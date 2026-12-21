use super::{I18n, Snapshot, TaskRecord};
use crate::stats::{
    labels::{entry, error, method, reason},
    model::StorageState,
};
pub(super) fn task_detail(i18n: I18n, task: &TaskRecord) -> Vec<String> {
    let obs = &task.observation;
    let na = i18n.text("tui.value.unavailable");
    vec![
        identity(i18n, task),
        message!(
            i18n,
            "tui.task.detail.started",
            entry = entry(i18n, task.entry),
            method = method(i18n, task.method),
            time = timestamp(task.started_at, false)
        ),
        message!(
            i18n,
            "tui.task.detail.delivered",
            delivered = bytes(task.delivered_bytes),
            size = task.size_bytes.map_or_else(|| na.into(), bytes),
            resumed = bytes(task.resumed_bytes)
        ),
        message!(
            i18n,
            "tui.task.detail.speed",
            elapsed = duration(task.elapsed_millis),
            average = speed(task.average_bytes_per_sec),
            peak = speed(task.peak_bytes_per_sec)
        ),
        message!(
            i18n,
            "tui.task.detail.upstream",
            down = bytes(task.upstream_bytes),
            up = bytes(task.upload_bytes)
        ),
        message!(
            i18n,
            "tui.task.detail.concurrency",
            segments = obs.segments,
            peak = obs.peak_concurrency
        ),
        message!(
            i18n,
            "tui.task.detail.probe",
            probe = obs.probe_millis.map_or_else(|| na.into(), duration),
            first_byte = obs.first_byte_millis.map_or_else(|| na.into(), duration)
        ),
        message!(
            i18n,
            "tui.task.detail.retries",
            retries = task.retries,
            limits = task.rate_limits
        ),
        message!(
            i18n,
            "tui.task.detail.segment_bytes",
            segment = bytes(obs.segment_bytes),
            retry = bytes(obs.retry_bytes),
            discarded = bytes(obs.discarded_segment_bytes)
        ),
        message!(
            i18n,
            "tui.task.detail.decision",
            reason = obs.reason.map_or("—", |value| reason(i18n, value)),
            error = task.error.map_or("—", |value| error(i18n, value))
        ),
        message!(
            i18n,
            "tui.task.detail.baseline",
            rate = obs.baseline_bytes_per_sec.map_or_else(|| na.into(), speed)
        ),
    ]
}

pub(super) fn identity(i18n: I18n, task: &TaskRecord) -> String {
    match (&task.domain, &task.filename) {
        (Some(domain), Some(filename)) => format!("{} · {}", clean(domain), clean(filename)),
        (Some(domain), None) => clean(domain),
        (None, Some(filename)) => clean(filename),
        _ => message!(i18n, "tui.task.private", entry = entry(i18n, task.entry)),
    }
}

pub(super) fn progress(task: &TaskRecord, wide: bool) -> String {
    let available = task.delivered_bytes.saturating_add(task.resumed_bytes);
    let Some(total) = task.size_bytes else {
        return format!("{} / ?", bytes(available));
    };
    let filled = (available as u128 * 5 / total.max(1) as u128).min(5) as usize;
    if !wide {
        return format!(
            "{}%",
            (available as u128 * 100 / total.max(1) as u128).min(100)
        );
    }
    format!(
        "{}{} {} / {}",
        "█".repeat(filled),
        "░".repeat(5 - filled),
        bytes(available),
        bytes(total)
    )
}

pub(super) fn bytes(value: u64) -> String {
    let mut scaled = value as f64;
    for unit in ["B", "KiB", "MiB", "GiB", "TiB", "PiB", "EiB"] {
        if scaled < 1024. || unit == "EiB" {
            return if unit == "B" {
                format!("{value} B")
            } else {
                format!("{scaled:.1} {unit}")
            };
        }
        scaled /= 1024.;
    }
    unreachable!()
}

pub(super) fn speed(value: u64) -> String {
    format!("{}/s", bytes(value))
}

pub(super) fn percent(i18n: I18n, n: u64, d: u64) -> String {
    if d == 0 {
        i18n.text("tui.value.unavailable").into()
    } else {
        format!("{:.1}%", n as f64 * 100. / d as f64)
    }
}

pub(super) fn uptime(seconds: u64) -> String {
    match seconds {
        0..60 => format!("{seconds}s"),
        60..3600 => format!("{}m {:02}s", seconds / 60, seconds % 60),
        3600..86400 => format!("{}h {:02}m", seconds / 3600, seconds / 60 % 60),
        _ => format!("{}d {:02}h", seconds / 86400, seconds / 3600 % 24),
    }
}

pub(super) fn duration(millis: u64) -> String {
    if millis < 1000 {
        format!("{millis} ms")
    } else if millis < 60_000 {
        format!("{:.1} s", millis as f64 / 1000.)
    } else {
        uptime(millis / 1000)
    }
}

pub(super) fn timestamp(seconds: i64, compact: bool) -> String {
    if seconds == 0 {
        return "—".into();
    }
    let Ok(utc) = time::OffsetDateTime::from_unix_timestamp(seconds) else {
        return "—".into();
    };
    let local = time::UtcOffset::local_offset_at(utc)
        .ok()
        .and_then(|offset| utc.checked_to_offset(offset))
        .unwrap_or(utc);
    if compact {
        return format!("{} {:02}:{:02}", local.date(), local.hour(), local.minute());
    }
    format!(
        "{:04}-{:02}-{:02} {:02}:{:02}:{:02} {}",
        local.year(),
        local.month() as u8,
        local.day(),
        local.hour(),
        local.minute(),
        local.second(),
        local.offset()
    )
}

pub(super) fn listen(i18n: I18n, snapshot: &Snapshot) -> String {
    snapshot.listen.map_or_else(
        || i18n.text("tui.service.no_listener").into(),
        |address| address.to_string(),
    )
}

pub(super) fn clean(text: &str) -> String {
    text.chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect()
}

pub(super) fn storage(i18n: I18n, value: StorageState) -> &'static str {
    i18n.text(match value {
        StorageState::Starting => "tui.service.storage.starting",
        StorageState::Ready => "tui.service.storage.ready",
        StorageState::Unavailable => "tui.service.storage.unavailable",
        StorageState::Disabled => "tui.service.storage.disabled",
    })
}
