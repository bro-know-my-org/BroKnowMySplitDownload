use super::model::{Entry, ErrorKind, Method, Mode, Outcome};
use crate::i18n::{I18n, Language};
use bkmsd_core::DecisionReason;

pub(super) fn entry(i18n: I18n, value: Entry) -> &'static str {
    i18n.text(match value {
        Entry::Forward => "task.entry.forward",
        Entry::Https => "task.entry.https",
        Entry::Serve => "task.entry.serve",
        Entry::Download => "task.entry.download",
    })
}

pub(super) fn method(i18n: I18n, value: Method) -> &'static str {
    i18n.text(match value {
        Method::Pending => "task.method.pending",
        Method::Stream => "task.method.stream",
        Method::Segmented => "task.method.segmented",
        Method::Shared => "task.method.shared",
        Method::Cache => "task.method.cache",
        Method::Tunnel => "task.method.tunnel",
        Method::TlsConnect => "task.method.tls_connect",
    })
}

pub(super) fn outcome(i18n: I18n, value: Outcome) -> &'static str {
    i18n.text(match value {
        Outcome::Active => "task.outcome.active",
        Outcome::Completed => "task.outcome.completed",
        Outcome::Failed => "task.outcome.failed",
        Outcome::Cancelled => "task.outcome.cancelled",
    })
}

pub(super) fn error(i18n: I18n, value: ErrorKind) -> &'static str {
    i18n.text(match value {
        ErrorKind::Timeout => "task.error.timeout",
        ErrorKind::Connection => "task.error.connection",
        ErrorKind::Tls => "task.error.tls",
        ErrorKind::Http => "task.error.http",
        ErrorKind::RateLimit => "task.error.rate_limit",
        ErrorKind::Segment => "task.error.segment",
        ErrorKind::Io => "task.error.io",
        ErrorKind::InvalidRequest => "task.error.invalid_request",
        ErrorKind::Statistics => "task.error.statistics",
    })
}

pub(super) fn reason(i18n: I18n, value: DecisionReason) -> &'static str {
    i18n.text(reason_labels(value).1)
}

// English history output predates the descriptive dashboard labels.
pub(super) fn history_reason(i18n: I18n, value: DecisionReason) -> &'static str {
    let (legacy, key) = reason_labels(value);
    match i18n.language() {
        Language::En => legacy,
        Language::Zh => i18n.text(key),
    }
}

fn reason_labels(value: DecisionReason) -> (&'static str, &'static str) {
    match value {
        DecisionReason::Disabled => ("Disabled", "task.reason.disabled"),
        DecisionReason::Method => ("Method", "task.reason.method"),
        DecisionReason::RequestBody => ("RequestBody", "task.reason.request_body"),
        DecisionReason::HttpsTunnel => ("HttpsTunnel", "task.reason.https_tunnel"),
        DecisionReason::RequestConditions => {
            ("RequestConditions", "task.reason.request_conditions")
        }
        DecisionReason::RequestRange => ("RequestRange", "task.reason.request_range"),
        DecisionReason::Encoding => ("Encoding", "task.reason.encoding"),
        DecisionReason::BelowThreshold => ("BelowThreshold", "task.reason.below_threshold"),
        DecisionReason::EmptyObject => ("EmptyObject", "task.reason.empty_object"),
        DecisionReason::RangeUnsupported => ("RangeUnsupported", "task.reason.range_unsupported"),
        DecisionReason::MissingValidator => ("MissingValidator", "task.reason.missing_validator"),
        DecisionReason::WeakValidator => ("WeakValidator", "task.reason.weak_validator"),
        DecisionReason::ProbeFailed => ("ProbeFailed", "task.reason.probe_failed"),
        DecisionReason::OriginLimited => ("OriginLimited", "task.reason.origin_limited"),
        DecisionReason::IncompatibleResponse => {
            ("IncompatibleResponse", "task.reason.incompatible_response")
        }
    }
}

pub(super) fn mode(i18n: I18n, value: Mode) -> &'static str {
    i18n.text(match value {
        Mode::Off => "tui.service.mode.off",
        Mode::Basic => "tui.service.mode.basic",
        Mode::Detailed => "tui.service.mode.detailed",
    })
}
