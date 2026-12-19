use super::{DAY, Metrics, Span};
use anyhow::{Result, ensure};
use rusqlite::{Connection, OptionalExtension, params};
use std::collections::BTreeMap;

const ARCHIVE_WIDTH: i64 = 900;

pub(super) fn add(conn: &Connection, deltas: &[(i64, Metrics)], now: i64) -> Result<()> {
    let cutoff = (now - 7 * DAY).div_euclid(ARCHIVE_WIDTH) * ARCHIVE_WIDTH;
    let mut sums = BTreeMap::<(i64, i64), Metrics>::new();
    let mut accumulate = |at: i64, metrics: Metrics| -> Result<()> {
        if metrics.is_empty() {
            return Ok(());
        }
        ensure!(
            (-62_167_219_200..253_402_214_400).contains(&at),
            "invalid metric timestamp"
        );
        let (tier, width) = if at >= cutoff {
            (0, 60)
        } else {
            (1, ARCHIVE_WIDTH)
        };
        let start = at.div_euclid(width) * width;
        sums.entry((tier, start)).or_default().add_assign(metrics);
        Ok(())
    };
    for &(at, metrics) in deltas {
        accumulate(at, metrics)?;
    }
    let mut old =
        conn.prepare_cached("SELECT start, data FROM metrics WHERE tier = 0 AND start < ?1")?;
    let mut rows = old.query([cutoff])?;
    while let Some(row) = rows.next()? {
        let data: String = row.get(1)?;
        accumulate(row.get(0)?, serde_json::from_str(&data)?)?;
    }
    drop(rows);
    conn.execute(
        "DELETE FROM metrics WHERE tier = 0 AND start < ?1",
        [cutoff],
    )?;
    let mut read =
        conn.prepare_cached("SELECT data FROM metrics WHERE tier = ?1 AND start = ?2")?;
    let mut merge = conn.prepare_cached(
        "INSERT INTO metrics VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT (tier, start) DO UPDATE SET data = excluded.data",
    )?;
    for ((tier, start), mut metrics) in sums {
        let old: Option<String> = read
            .query_row(params![tier, start], |row| row.get(0))
            .optional()?;
        if let Some(data) = old {
            metrics.add_assign(serde_json::from_str(&data)?);
        }
        let mut data = serde_json::to_value(metrics)?;
        if let Some(fields) = data.as_object_mut() {
            fields.retain(|_, value| value.as_u64() != Some(0));
        }
        let width = if tier == 0 { 60 } else { ARCHIVE_WIDTH };
        merge.execute(params![tier, start, start + width, data.to_string()])?;
    }
    Ok(())
}

pub(super) fn totals(conn: &Connection, range: Span) -> Result<Metrics> {
    let (from, to) = range.bounds()?;
    // Modern civil offsets and transitions align to 15 minutes, including :30 and :45 offsets.
    // For a custom zone with a different offset, attribute a partial bucket by its midpoint.
    let mut stmt = conn.prepare_cached(
        "SELECT data FROM metrics WHERE start < ?2 AND end > ?1
         AND start + (end - start) / 2 >= ?1 AND start + (end - start) / 2 < ?2",
    )?;
    let mut rows = stmt.query(params![from, to])?;
    let mut total = Metrics::default();
    while let Some(row) = rows.next()? {
        let data: String = row.get(0)?;
        total.add_assign(serde_json::from_str(&data)?);
    }
    Ok(total)
}
