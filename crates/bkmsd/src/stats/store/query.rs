use super::TaskRecord;
use crate::stats::config::normalize_host;
use anyhow::{Result, bail};
use rusqlite::{Connection, params};
use serde::Serialize;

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
