use super::{Retention, Span, Store, TaskRecord};
use crate::stats::{
    config::normalize_host,
    model::{Method, Outcome},
};
use anyhow::{Result, bail};
use bkmsd_core::DecisionReason;
use rusqlite::{Connection, params};
use serde::Serialize;
use std::collections::BTreeMap;

#[derive(Clone, Copy, Default, clap::ValueEnum)]
pub enum Sort {
    #[default]
    Newest,
    Oldest,
    Largest,
    Fastest,
}

#[derive(Clone)]
pub struct Filter {
    pub range: Span,
    pub domain: Option<String>,
    pub outcome: Option<Outcome>,
    pub method: Option<Method>,
    pub limit: usize,
    pub sort: Sort,
    pub errors_only: bool,
    pub retention: Retention,
}

impl Default for Filter {
    fn default() -> Self {
        Self {
            range: Span::default(),
            domain: None,
            outcome: None,
            method: None,
            limit: 100,
            sort: Sort::Newest,
            errors_only: false,
            retention: Retention::default(),
        }
    }
}

#[derive(Default, Serialize)]
pub struct TaskSummary {
    pub requests: u64,
    pub upload_bytes: u64,
    pub accelerated_downloads: u64,
    pub tasks: u64,
    pub delivered_bytes: u64,
    pub upstream_bytes: u64,
    pub elapsed_millis: u64,
    pub retries: u64,
    pub rate_limits: u64,
    pub outcomes: BTreeMap<String, u64>,
}

#[derive(Serialize)]
pub struct DomainRow {
    pub domain: String,
    pub totals: TaskSummary,
}

#[derive(Default, Serialize)]
pub struct Acceleration {
    pub reasons: Vec<(DecisionReason, u64)>,
    pub peak_concurrency: Option<u64>,
    pub estimate: Option<Estimate>,
    pub totals: TaskSummary,
    pub methods: BTreeMap<String, TaskSummary>,
    pub errors: BTreeMap<String, u64>,
}

#[derive(Serialize)]
pub struct Estimate {
    pub samples: u64,
    pub baseline_bytes_per_sec: u64,
    pub actual_bytes_per_sec: u64,
    pub speedup: f64,
    pub saved_seconds: f64,
}

impl Acceleration {
    pub(super) fn record_reason(&mut self, reason: DecisionReason, requests: u64) {
        if let Some(row) = self.reasons.iter_mut().find(|row| row.0 == reason) {
            row.1 = row.1.saturating_add(requests);
        } else {
            self.reasons.push((reason, requests));
        }
    }
}

impl TaskSummary {
    fn add(&mut self, task: &TaskRecord, outcome: &str) {
        self.merge(
            &Self {
                requests: 1,
                tasks: u64::from(task.download),
                delivered_bytes: task.delivered_bytes,
                upstream_bytes: task.upstream_bytes,
                upload_bytes: task.upload_bytes,
                elapsed_millis: task.elapsed_millis,
                retries: task.retries,
                rate_limits: task.rate_limits,
                ..Self::default()
            },
            outcome,
            task.method == Method::Segmented,
        );
    }

    pub(super) fn merge(&mut self, other: &Self, outcome: &str, segmented: bool) {
        self.requests = self.requests.saturating_add(other.requests);
        self.tasks = self.tasks.saturating_add(other.tasks);
        self.delivered_bytes = self.delivered_bytes.saturating_add(other.delivered_bytes);
        self.upstream_bytes = self.upstream_bytes.saturating_add(other.upstream_bytes);
        self.upload_bytes = self.upload_bytes.saturating_add(other.upload_bytes);
        self.elapsed_millis = self.elapsed_millis.saturating_add(other.elapsed_millis);
        self.retries = self.retries.saturating_add(other.retries);
        self.rate_limits = self.rate_limits.saturating_add(other.rate_limits);
        if segmented {
            self.accelerated_downloads = self.accelerated_downloads.saturating_add(other.tasks);
        }
        let count = self.outcomes.entry(outcome.to_owned()).or_default();
        *count = count.saturating_add(other.tasks);
    }
}

impl Store {
    pub fn history(&self, filter: &Filter) -> Result<Vec<TaskRecord>> {
        let mut tasks = Vec::new();
        self.history_each(filter, |task| {
            tasks.push(task);
            Ok(())
        })?;
        Ok(tasks)
    }

    pub fn history_each(
        &self,
        filter: &Filter,
        visit: impl FnMut(TaskRecord) -> Result<()>,
    ) -> Result<()> {
        self.visit_tasks(filter, filter.limit.try_into().unwrap_or(-1), false, visit)
    }

    pub fn domains(&self, filter: &Filter) -> Result<Vec<DomainRow>> {
        let mut domains = Vec::new();
        self.domains_each(filter, |domain| {
            domains.push(domain);
            Ok(())
        })?;
        Ok(domains)
    }

    pub fn domains_each(
        &self,
        filter: &Filter,
        mut visit: impl FnMut(DomainRow) -> Result<()>,
    ) -> Result<()> {
        let (from, to) = filter.range.bounds()?;
        let from = from.max(retained_since(filter.retention.domain_days));
        let outcome = filter.outcome.as_ref().map(label).transpose()?;
        let method = filter.method.as_ref().map(label).transpose()?;
        let order = match filter.sort {
            Sort::Oldest => "first ASC",
            Sort::Fastest => "speed DESC",
            Sort::Newest => "latest DESC",
            Sort::Largest => "delivered DESC",
        };
        let mut stmt = self.conn.prepare_cached(&format!(
            "SELECT domain,COUNT(*),COALESCE(SUM(data ->> '$.download'),0),
             COALESCE(SUM(data ->> '$.delivered_bytes'),0) AS delivered,
             COALESCE(SUM(data ->> '$.upstream_bytes'),0),COALESCE(SUM(data ->> '$.upload_bytes'),0),
             COALESCE(SUM(data ->> '$.elapsed_millis'),0),COALESCE(SUM(data ->> '$.retries'),0),
             COALESCE(SUM(data ->> '$.rate_limits'),0),
             SUM(CASE WHEN method='segmented' AND data ->> '$.download' THEN 1 ELSE 0 END),
             MAX(data ->> '$.average_bytes_per_sec') AS speed, MIN(ended_at) AS first, MAX(ended_at) AS latest
             FROM (
                 SELECT ended_at,domain,outcome,method,has_error,data FROM domain_history
                 UNION ALL SELECT ended_at,domain,outcome,method,has_error,data FROM tasks WHERE domain IS NOT NULL
             ) WHERE ended_at >= ?1 AND ended_at < ?2 AND (?3 IS NULL OR domain=?3)
             AND (?4 IS NULL OR outcome=?4) AND (?5 IS NULL OR method=?5)
             AND (?6=0 OR has_error=1)
             GROUP BY domain ORDER BY {order}, domain LIMIT ?7"
        ))?;
        let mut rows = stmt.query(params![
            from,
            to,
            filter.domain,
            outcome,
            method,
            filter.errors_only,
            i64::try_from(filter.limit).unwrap_or(-1)
        ])?;
        while let Some(row) = rows.next()? {
            visit(DomainRow {
                domain: row.get(0)?,
                totals: TaskSummary {
                    requests: row.get::<_, i64>(1)?.max(0) as u64,
                    tasks: row.get::<_, i64>(2)?.max(0) as u64,
                    delivered_bytes: row.get::<_, i64>(3)?.max(0) as u64,
                    upstream_bytes: row.get::<_, i64>(4)?.max(0) as u64,
                    upload_bytes: row.get::<_, i64>(5)?.max(0) as u64,
                    elapsed_millis: row.get::<_, i64>(6)?.max(0) as u64,
                    retries: row.get::<_, i64>(7)?.max(0) as u64,
                    rate_limits: row.get::<_, i64>(8)?.max(0) as u64,
                    accelerated_downloads: row.get::<_, i64>(9)?.max(0) as u64,
                    ..Default::default()
                },
            })?;
        }
        Ok(())
    }

    pub fn acceleration(&self, filter: &Filter) -> Result<Acceleration> {
        if filter.domain.is_none() {
            return super::analytics::query(&self.conn, filter);
        }
        let mut summary = Acceleration::default();
        self.visit_tasks(filter, -1, true, |task| {
            let outcome = label(&task.outcome)?;
            summary.totals.add(&task, &outcome);
            if let Some(reason) = task.observation.reason {
                summary.record_reason(reason, 1);
            }
            let peak = task.observation.peak_concurrency;
            summary.peak_concurrency = summary.peak_concurrency.max((peak > 0).then_some(peak));
            summary
                .methods
                .entry(label(&task.method)?)
                .or_default()
                .add(&task, &outcome);
            if let Some(error) = &task.error {
                let count = summary.errors.entry(label(error)?).or_default();
                *count = count.saturating_add(1);
            }
            Ok(())
        })?;
        summary
            .reasons
            .sort_by_key(|(_, count)| std::cmp::Reverse(*count));
        Ok(summary)
    }

    fn visit_tasks(
        &self,
        filter: &Filter,
        limit: i64,
        domains: bool,
        mut visit: impl FnMut(TaskRecord) -> Result<()>,
    ) -> Result<()> {
        let (from, to) = filter.range.bounds()?;
        let domain_since = retained_since(filter.retention.domain_days);
        let from = if domains {
            from.max(domain_since)
        } else {
            let days = if filter.errors_only {
                filter.retention.error_days
            } else {
                filter.retention.task_days
            };
            let from = from.max(retained_since(days));
            if filter.domain.is_some() {
                from.max(domain_since)
            } else {
                from
            }
        };
        let domain = filter
            .domain
            .as_deref()
            .map(|domain| normalize_host(domain).unwrap_or_default());
        let outcome = filter.outcome.as_ref().map(label).transpose()?;
        let method = filter.method.as_ref().map(label).transpose()?;
        let order = if domains {
            "ended_at DESC"
        } else {
            match filter.sort {
                Sort::Newest => "ended_at DESC, id DESC",
                Sort::Oldest => "ended_at ASC, id ASC",
                Sort::Largest => "bytes_order DESC, ended_at DESC, id DESC",
                Sort::Fastest => "speed_order DESC, ended_at DESC, id DESC",
            }
        };
        let source = if domains {
            "(SELECT ended_at, domain, outcome, method, has_error, data FROM domain_history
              UNION ALL SELECT ended_at, domain, outcome, method, has_error, data
                        FROM tasks WHERE domain IS NOT NULL)"
        } else {
            "tasks"
        };
        let mut stmt = self.conn.prepare_cached(&format!(
            "SELECT domain, data FROM {source} WHERE ended_at >= ?1 AND ended_at < ?2
             AND (?3 IS NULL OR domain = ?3) AND (?4 IS NULL OR outcome = ?4)
             AND (?5 IS NULL OR method = ?5)
             AND ((?6 = 1 AND has_error = 1)
                OR (?6 = 0 AND (?8 = 1 OR (data ->> '$.detailed' = 1 AND data ->> '$.download' = 1))))
             AND (?8 = 1 OR has_error = 0 OR ended_at >= ?9)
             ORDER BY {order} LIMIT ?7",
        ))?;
        let mut rows = stmt.query(params![
            from,
            to,
            domain,
            outcome,
            method,
            filter.errors_only,
            limit,
            domains,
            retained_since(filter.retention.error_days)
        ])?;
        while let Some(row) = rows.next()? {
            let data: String = row.get(1)?;
            let mut task: TaskRecord = serde_json::from_str(&data)?;
            task.domain = row.get(0)?;
            if task.ended_at < domain_since {
                task.domain = None;
                task.filename = None;
            }
            visit(task)?;
        }
        Ok(())
    }
}

fn retained_since(days: u32) -> i64 {
    crate::stats::model::now().saturating_sub(i64::from(days) * super::DAY)
}

pub(super) fn insert_tasks(conn: &Connection, tasks: &[TaskRecord]) -> Result<()> {
    let mut insert = conn.prepare_cached(
        "INSERT INTO tasks (ended_at, domain, outcome, method, has_error, bytes_order, speed_order, data)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
    )?;
    for task in tasks {
        if !task.detailed && task.error.is_none() {
            continue;
        }
        let mut task = if task.detailed {
            task.clone()
        } else {
            TaskRecord {
                started_at: task.started_at,
                ended_at: task.ended_at,
                entry: task.entry,
                method: task.method,
                outcome: task.outcome,
                error: task.error,
                ..Default::default()
            }
        };
        let domain = task.domain.take().as_deref().and_then(normalize_host);
        task.filename = task.filename.filter(|name| {
            domain.is_some()
                && !name.is_empty()
                && name.len() <= 192
                && !matches!(name.as_str(), "." | "..")
                && !name.contains(['/', '\\', ':', '?', '#', '%', '@', '='])
                && !name.chars().any(char::is_control)
        });
        insert.execute(params![
            task.ended_at,
            domain,
            label(&task.outcome)?,
            label(&task.method)?,
            task.error.is_some(),
            signed_order(task.delivered_bytes),
            signed_order(task.average_bytes_per_sec),
            serde_json::to_string(&task)?,
        ])?;
    }
    Ok(())
}

fn signed_order(value: u64) -> i64 {
    (value as i64) ^ i64::MIN
}

pub(super) fn label(value: &impl Serialize) -> Result<String> {
    match serde_json::to_value(value)? {
        serde_json::Value::String(name) => Ok(name),
        _ => bail!("invalid statistics enumeration"),
    }
}
