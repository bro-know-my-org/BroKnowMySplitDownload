use super::{DecisionReason, Snapshot, TaskRecord};

pub(super) fn task_detail(task: &TaskRecord) -> Vec<String> {
    let obs = &task.observation;
    vec![
        identity(task),
        format!(
            "{:?} · {:?} · started {}",
            task.entry,
            task.method,
            timestamp(task.started_at, false)
        ),
        format!(
            "Delivered {} · size {} · resumed {}",
            bytes(task.delivered_bytes),
            task.size_bytes.map_or("N/A".into(), bytes),
            bytes(task.resumed_bytes)
        ),
        format!(
            "Elapsed {} · avg {} · peak {}",
            duration(task.elapsed_millis),
            speed(task.average_bytes_per_sec),
            speed(task.peak_bytes_per_sec)
        ),
        format!(
            "Upstream down {} · up {}",
            bytes(task.upstream_bytes),
            bytes(task.upload_bytes)
        ),
        format!(
            "Segments {} · peak concurrency {}",
            obs.segments, obs.peak_concurrency
        ),
        format!(
            "Probe {} · first byte {}",
            obs.probe_millis.map_or("N/A".into(), duration),
            obs.first_byte_millis.map_or("N/A".into(), duration)
        ),
        format!(
            "Retries {} · rate limits {}",
            task.retries, task.rate_limits
        ),
        format!(
            "Segment {} · retry {} · discarded {}",
            bytes(obs.segment_bytes),
            bytes(obs.retry_bytes),
            bytes(obs.discarded_segment_bytes)
        ),
        format!(
            "Decision {} · error {}",
            obs.reason.map_or("—", reason),
            task.error.map_or("—".into(), |value| format!("{value:?}"))
        ),
        format!(
            "Single-connection baseline {}",
            obs.baseline_bytes_per_sec.map_or("N/A".into(), speed)
        ),
    ]
}

pub(super) fn identity(task: &TaskRecord) -> String {
    match (&task.domain, &task.filename) {
        (Some(domain), Some(filename)) => format!("{} · {}", clean(domain), clean(filename)),
        (Some(domain), None) => clean(domain),
        (None, Some(filename)) => clean(filename),
        _ => format!("{:?} · private", task.entry),
    }
}

pub(super) fn progress(task: &TaskRecord) -> String {
    let available = task.delivered_bytes.saturating_add(task.resumed_bytes);
    let Some(total) = task.size_bytes else {
        return format!("{} / ?", bytes(available));
    };
    let filled = (available as u128 * 5 / total.max(1) as u128).min(5) as usize;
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

pub(super) fn percent(n: u64, d: u64) -> String {
    if d == 0 {
        "N/A".into()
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

pub(super) fn listen(snapshot: &Snapshot) -> String {
    snapshot
        .listen
        .map_or("No listener".into(), |address| address.to_string())
}

pub(super) fn clean(text: &str) -> String {
    text.chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect()
}

pub(super) fn reason(reason: DecisionReason) -> &'static str {
    match reason {
        DecisionReason::Disabled => "Acceleration disabled",
        DecisionReason::Method => "Request method",
        DecisionReason::RequestBody => "Request body",
        DecisionReason::HttpsTunnel => "HTTPS passthrough tunnel",
        DecisionReason::RequestConditions => "Request conditions",
        DecisionReason::RequestRange => "Client Range request",
        DecisionReason::Encoding => "Content encoding",
        DecisionReason::BelowThreshold => "Below size threshold",
        DecisionReason::EmptyObject => "Empty object",
        DecisionReason::RangeUnsupported => "Range unsupported",
        DecisionReason::MissingValidator => "Missing validator",
        DecisionReason::WeakValidator => "Weak validator",
        DecisionReason::ProbeFailed => "Probe failed",
        DecisionReason::OriginLimited => "Origin limited concurrency",
        DecisionReason::IncompatibleResponse => "Incompatible upstream response",
    }
}
