use super::{
    Filter, TaskRecord,
    query::{Acceleration, TaskSummary, label},
};
use crate::stats::model::Method;
use anyhow::Result;
use bkmsd_core::DecisionReason;
use rusqlite::{Connection, params};

pub const SCHEMA: &str = "
CREATE TABLE analytics (
    start INTEGER NOT NULL,
    method TEXT NOT NULL,
    outcome TEXT NOT NULL,
    reason TEXT NOT NULL,
    error TEXT NOT NULL,
    requests INTEGER NOT NULL,
    downloads INTEGER NOT NULL,
    delivered INTEGER NOT NULL,
    upstream INTEGER NOT NULL,
    upload INTEGER NOT NULL,
    elapsed INTEGER NOT NULL,
    retries INTEGER NOT NULL,
    limited INTEGER NOT NULL,
    peak INTEGER NOT NULL,
    PRIMARY KEY (start, method, outcome, reason, error)
) STRICT, WITHOUT ROWID;
";

pub fn insert(conn: &Connection, tasks: &[TaskRecord]) -> Result<()> {
    let mut stmt = conn.prepare_cached(
        "INSERT INTO analytics VALUES (?1,?2,?3,?4,?5,1,?6,?7,?8,?9,?10,?11,?12,?13)
         ON CONFLICT (start,method,outcome,reason,error) DO UPDATE SET
         requests=requests+1, downloads=downloads+excluded.downloads,
         delivered=delivered+excluded.delivered, upstream=upstream+excluded.upstream,
         upload=upload+excluded.upload, elapsed=elapsed+excluded.elapsed,
         retries=retries+excluded.retries, limited=limited+excluded.limited,
         peak=MAX(peak,excluded.peak)",
    )?;
    let number = |n: u64| i64::try_from(n).unwrap_or(i64::MAX);
    for task in tasks {
        stmt.execute(params![
            task.ended_at.div_euclid(900) * 900,
            label(&task.method)?,
            label(&task.outcome)?,
            task.observation
                .reason
                .map(|reason| label(&reason))
                .transpose()?
                .unwrap_or_default(),
            task.error
                .map(|error| label(&error))
                .transpose()?
                .unwrap_or_default(),
            i64::from(task.download),
            number(task.delivered_bytes),
            number(task.upstream_bytes),
            number(task.upload_bytes),
            number(task.elapsed_millis),
            number(task.retries),
            number(task.rate_limits),
            number(task.observation.peak_concurrency),
        ])?;
    }
    Ok(())
}

pub fn query(conn: &Connection, filter: &Filter) -> Result<Acceleration> {
    let (from, to) = filter.range.bounds()?;
    let method = filter.method.as_ref().map(label).transpose()?;
    let outcome = filter.outcome.as_ref().map(label).transpose()?;
    let mut stmt = conn.prepare_cached(
        "SELECT method,outcome,reason,error,SUM(requests),SUM(downloads),SUM(delivered),
         SUM(upstream),SUM(upload),SUM(elapsed),SUM(retries),SUM(limited),MAX(peak) FROM analytics
         WHERE start + 450 >= ?1 AND start + 450 < ?2 AND (?3 IS NULL OR method = ?3)
         AND (?4 IS NULL OR outcome = ?4) AND (?5 = 0 OR error != '')
         GROUP BY method,outcome,reason,error",
    )?;
    let mut rows = stmt.query(params![from, to, method, outcome, filter.errors_only])?;
    let mut summary = Acceleration::default();
    while let Some(row) = rows.next()? {
        let method: String = row.get(0)?;
        let outcome: String = row.get(1)?;
        let reason: String = row.get(2)?;
        let error: String = row.get(3)?;
        let requests: u64 = row.get::<_, i64>(4)?.max(0) as u64;
        let totals = TaskSummary {
            requests,
            tasks: row.get::<_, i64>(5)?.max(0) as u64,
            delivered_bytes: row.get::<_, i64>(6)?.max(0) as u64,
            upstream_bytes: row.get::<_, i64>(7)?.max(0) as u64,
            upload_bytes: row.get::<_, i64>(8)?.max(0) as u64,
            elapsed_millis: row.get::<_, i64>(9)?.max(0) as u64,
            retries: row.get::<_, i64>(10)?.max(0) as u64,
            rate_limits: row.get::<_, i64>(11)?.max(0) as u64,
            ..Default::default()
        };
        let peak: u64 = row.get::<_, i64>(12)?.max(0) as u64;
        summary.peak_concurrency = summary.peak_concurrency.max((peak > 0).then_some(peak));
        let segmented = method == label(&Method::Segmented)?;
        if !reason.is_empty() {
            let reason: DecisionReason = serde_json::from_value(serde_json::Value::String(reason))?;
            summary.record_reason(reason, requests);
        }
        if !error.is_empty() {
            *summary.errors.entry(error).or_default() += requests;
        }
        summary.totals.merge(&totals, &outcome, segmented);
        summary
            .methods
            .entry(method)
            .or_default()
            .merge(&totals, &outcome, segmented);
    }
    summary
        .reasons
        .sort_by_key(|(_, count)| std::cmp::Reverse(*count));
    Ok(summary)
}
