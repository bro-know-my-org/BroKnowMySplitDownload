use super::model::{Metrics, TaskRecord};
use anyhow::{Result, ensure};
use rusqlite::{
    Connection, ErrorCode, OpenFlags, OptionalExtension, TransactionBehavior::Immediate, params,
};
use std::{
    io::ErrorKind,
    path::Path,
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

mod analytics;
mod query;
mod rollup;

pub use query::{Acceleration, DomainRow, Filter, Sort, TaskSummary};

const SCHEMA_VERSION: i64 = 1;
const DAY: i64 = 86_400;
const BUSY_TIMEOUT: Duration = Duration::from_secs(2);
const SCHEMA: &str = "
CREATE TABLE state (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    database_id BLOB NOT NULL,
    generation INTEGER NOT NULL,
    cleared_at_millis INTEGER NOT NULL,
    clear_floor_millis INTEGER NOT NULL,
    maintained_at INTEGER NOT NULL,
    receipt_floor INTEGER NOT NULL
) STRICT;
INSERT INTO state VALUES (1, randomblob(16), 0, -1, -1, -62167219200, -62167219200);
CREATE TABLE clears (
    generation INTEGER PRIMARY KEY,
    from_utc INTEGER NOT NULL,
    to_utc INTEGER NOT NULL,
    at_millis INTEGER NOT NULL
) STRICT;
CREATE TABLE receipts (
    id BLOB PRIMARY KEY,
    issued_at INTEGER NOT NULL
) STRICT, WITHOUT ROWID;
CREATE INDEX receipt_age ON receipts (issued_at);
CREATE TABLE metrics (
    tier INTEGER NOT NULL,
    start INTEGER NOT NULL,
    end INTEGER NOT NULL,
    data TEXT NOT NULL,
    PRIMARY KEY (tier, start)
) STRICT, WITHOUT ROWID;
CREATE INDEX metric_age ON metrics (start);
CREATE TABLE tasks (
    id INTEGER PRIMARY KEY,
    ended_at INTEGER NOT NULL,
    domain TEXT,
    outcome TEXT NOT NULL,
    method TEXT NOT NULL,
    has_error INTEGER NOT NULL,
    bytes_order INTEGER NOT NULL,
    speed_order INTEGER NOT NULL,
    data TEXT NOT NULL
) STRICT;
CREATE INDEX task_age ON tasks (ended_at);
CREATE INDEX error_age ON tasks (ended_at) WHERE has_error = 1;
CREATE INDEX task_domain ON tasks (domain, ended_at);
CREATE TABLE domain_history (
    ended_at INTEGER NOT NULL,
    domain TEXT NOT NULL,
    outcome TEXT NOT NULL,
    method TEXT NOT NULL,
    has_error INTEGER NOT NULL,
    data TEXT NOT NULL
) STRICT;
CREATE INDEX domain_history_age ON domain_history (ended_at);
";

#[derive(Clone, Copy, Default)]
pub struct Span {
    pub from: Option<i64>,
    pub to: Option<i64>,
}

impl Span {
    fn bounds(self) -> Result<(i64, i64)> {
        let from = self.from.unwrap_or(i64::MIN);
        let to = self.to.unwrap_or(i64::MAX);
        ensure!(from <= to, "invalid statistics time range");
        Ok((from, to))
    }
}

#[derive(Clone, Copy)]
pub struct Retention {
    pub task_days: u32,
    pub error_days: u32,
    pub domain_days: u32,
}

impl Default for Retention {
    fn default() -> Self {
        Self {
            task_days: 30,
            error_days: 7,
            domain_days: 90,
        }
    }
}

pub struct MetricSample {
    pub since_millis: i64,
    pub at_millis: i64,
    pub delta: Metrics,
}

/// Populate once, then pass the same batch back on a retry.
pub struct Batch {
    database_id: Vec<u8>,
    id: Vec<u8>,
    issued_at: i64,
    generation: i64,
    pub metrics: Vec<MetricSample>,
    pub tasks: Vec<TaskRecord>,
    pub retention: Retention,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WriteOutcome {
    Applied,
    Duplicate,
    StaleGeneration,
    Expired,
}

pub struct Store {
    path: std::path::PathBuf,
    conn: Connection,
    database_id: Vec<u8>,
    max_pages: Option<i64>,
}

impl Store {
    /// The caller prepares and validates a private directory and database path.
    pub fn writer(path: &Path, max_db_mib: u32) -> Result<Self> {
        ensure!(
            max_db_mib > 0,
            "statistics database budget must be positive"
        );
        let mut conn = Connection::open_with_flags(
            path,
            OpenFlags::default() | OpenFlags::SQLITE_OPEN_NOFOLLOW,
        )?;
        conn.busy_timeout(BUSY_TIMEOUT)?;
        let start = Instant::now();
        // SQLite can bypass its busy handler while changing journal modes.
        loop {
            match initialize(&mut conn) {
                Err(error) if is_busy(&error) && start.elapsed() < BUSY_TIMEOUT => {
                    thread::sleep(Duration::from_millis(10));
                }
                result => break result?,
            }
        }
        conn.execute_batch("PRAGMA secure_delete = ON; PRAGMA synchronous = FULL;")?;
        let page_size = pragma_i64(&conn, "page_size")?;
        let max_pages = i64::from(max_db_mib) * 1_048_576 / page_size;
        conn.pragma_update(None, "wal_autocheckpoint", (max_pages / 4).clamp(1, 256))?;
        Self::open(conn, path, Some(max_pages))
    }

    pub fn reader(path: &Path) -> Result<Option<Self>> {
        match path.metadata() {
            Ok(_) => {}
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        }
        let conn = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NOFOLLOW,
        )?;
        conn.busy_timeout(BUSY_TIMEOUT)?;
        let version = schema_version(&conn)?;
        if version == 0
            && conn.query_row("SELECT COUNT(*) FROM sqlite_schema", [], |row| {
                row.get::<_, i64>(0)
            })? == 0
        {
            return Ok(None);
        }
        check_version(version)?;
        Self::open(conn, path, None).map(Some)
    }

    /// Inspect an offline database without causing SQLite to create WAL sidecars.
    pub fn inspect(path: &Path) -> Result<bool> {
        let meta = match path.metadata() {
            Ok(meta) => meta,
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(false),
            Err(error) => return Err(error.into()),
        };
        if meta.len() == 0 {
            return Ok(false);
        }
        let mut wal = path.as_os_str().to_os_string();
        wal.push("-wal");
        let mut shm = path.as_os_str().to_os_string();
        shm.push("-shm");
        if Path::new(&wal).is_file() && Path::new(&shm).is_file() {
            return Ok(Self::reader(path)?.is_some());
        }
        let address = url::Url::from_file_path(path)
            .map_err(|()| anyhow::anyhow!("invalid statistics database path"))?;
        let conn = Connection::open_with_flags(
            format!("{address}?immutable=1"),
            OpenFlags::SQLITE_OPEN_READ_ONLY
                | OpenFlags::SQLITE_OPEN_URI
                | OpenFlags::SQLITE_OPEN_NOFOLLOW,
        )?;
        check_version(schema_version(&conn)?)?;
        Self::open(conn, path, None).map(|_| true)
    }

    fn open(conn: Connection, path: &Path, max_pages: Option<i64>) -> Result<Self> {
        let database_id =
            conn.query_row("SELECT database_id FROM state WHERE id = 1", [], |row| {
                row.get(0)
            })?;
        Ok(Self {
            path: path.to_path_buf(),
            conn,
            database_id,
            max_pages,
        })
    }

    pub fn generation(&self) -> Result<i64> {
        Ok(self
            .conn
            .query_row("SELECT generation FROM state WHERE id = 1", [], |row| {
                row.get(0)
            })?)
    }

    pub fn maintain(&mut self, retention: Retention) -> Result<()> {
        let last =
            self.conn
                .query_row("SELECT maintained_at FROM state WHERE id = 1", [], |row| {
                    row.get::<_, i64>(0)
                })?;
        if now()?.saturating_sub(last) >= 3600 {
            let batch = self.batch(self.generation()?, retention)?;
            self.write(&batch)?;
        }
        Ok(())
    }

    /// Use the generation attached to the observations as they were collected.
    pub fn batch(&self, generation: i64, retention: Retention) -> Result<Batch> {
        Ok(Batch {
            database_id: self.database_id.clone(),
            id: self
                .conn
                .query_row("SELECT randomblob(16)", [], |row| row.get(0))?,
            issued_at: self.conn.query_row(
                "SELECT MAX(?1, maintained_at, receipt_floor) FROM state WHERE id = 1",
                [now()?],
                |row| row.get(0),
            )?,
            generation,
            metrics: Vec::new(),
            tasks: Vec::new(),
            retention,
        })
    }

    /// Errors before a known commit may be retried with the same batch ID.
    /// Receipts expire after a day or earlier under disk pressure.
    pub fn write(&mut self, batch: &Batch) -> Result<WriteOutcome> {
        let max_pages = self
            .max_pages
            .ok_or_else(|| anyhow::anyhow!("statistics store is read-only"))?;
        ensure!(
            batch.database_id == self.database_id,
            "batch belongs to another statistics database"
        );
        self.check_wal_budget(max_pages)?;
        let now = now()?;
        let tx = self.conn.transaction_with_behavior(Immediate)?;
        let (generation, maintained_at, receipt_floor, clear_floor) = tx.query_row(
            "SELECT generation, maintained_at, receipt_floor, clear_floor_millis FROM state WHERE id = 1",
            [],
            |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, i64>(3)?,
                ))
            },
        )?;
        if batch.issued_at < receipt_floor.max(now.saturating_sub(DAY)) {
            return Ok(WriteOutcome::Expired);
        }
        let mut statement = tx.prepare_cached(
            "SELECT from_utc, to_utc, at_millis FROM clears ORDER BY generation DESC",
        )?;
        let clears = statement
            .query_map([], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, i64>(2)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        drop(statement);
        if generation.saturating_sub(batch.generation) > 128 && clears.len() == 128 {
            return Ok(WriteOutcome::StaleGeneration);
        }
        let cleared = |since: i64, from: i64, at: i64| {
            since <= clear_floor
                || clears
                    .iter()
                    .any(|&(first, last, changed)| first <= at && from < last && since <= changed)
        };
        let has_data = !batch.metrics.is_empty() || !batch.tasks.is_empty();
        let metrics = batch
            .metrics
            .iter()
            .filter_map(|sample| {
                let at = sample.at_millis.div_euclid(1000);
                let from = sample.since_millis.div_euclid(1000);
                (!cleared(sample.since_millis, from, at)).then_some((at, sample.delta))
            })
            .collect::<Vec<_>>();
        let tasks = batch
            .tasks
            .iter()
            .filter(|task| {
                let since = if task.started_at_millis == 0 {
                    task.started_at.saturating_mul(1000)
                } else {
                    task.started_at_millis
                };
                !cleared(since, task.ended_at, task.ended_at)
            })
            .cloned()
            .collect::<Vec<_>>();
        if has_data {
            if metrics.is_empty() && tasks.is_empty() {
                return Ok(WriteOutcome::StaleGeneration);
            }
            let inserted = tx.execute(
                "INSERT INTO receipts VALUES (?1, ?2) ON CONFLICT DO NOTHING",
                params![batch.id, batch.issued_at],
            )?;
            if inserted == 0 {
                return Ok(WriteOutcome::Duplicate);
            }
        }
        let latest = now.max(maintained_at);
        rollup::add(&tx, &metrics, latest)?;
        query::insert_tasks(&tx, &tasks)?;
        analytics::insert(&tx, &tasks)?;
        if latest.saturating_sub(maintained_at) >= 3600 {
            prune(&tx, batch.retention, latest)?;
            tx.execute("UPDATE state SET maintained_at = ?1 WHERE id = 1", [latest])?;
            expire_receipts(&tx, latest.saturating_sub(DAY))?;
        }
        let compacted = trim_to_budget(&tx, max_pages)?;
        tx.commit()?;
        if compacted {
            self.checkpoint();
        }
        Ok(WriteOutcome::Applied)
    }

    /// Delete exact task times and all metric buckets overlapping the range.
    pub fn clear(&mut self, range: Span) -> Result<()> {
        let budget = self
            .max_pages
            .ok_or_else(|| anyhow::anyhow!("statistics store is read-only"))?;
        let (from, to) = range.bounds()?;
        if from == to {
            return Ok(());
        }
        self.check_wal_budget(budget)?;
        let tx = self.conn.transaction_with_behavior(Immediate)?;
        let cleared_at = super::model::now_millis();
        tx.execute(
            "UPDATE state SET generation = generation + 1, cleared_at_millis = ?1 WHERE id = 1",
            [cleared_at],
        )?;
        tx.execute(
            "INSERT INTO clears SELECT generation, ?1, ?2, ?3 FROM state WHERE id = 1",
            params![from, to, cleared_at],
        )?;
        tx.execute("UPDATE state SET clear_floor_millis = MAX(clear_floor_millis,
            COALESCE((SELECT MAX(at_millis) FROM clears WHERE generation <= state.generation - 128), -1))
            WHERE id = 1", [])?;
        tx.execute(
            "DELETE FROM clears WHERE generation <= (SELECT generation - 128 FROM state WHERE id = 1)",
            [],
        )?;
        tx.execute(
            "DELETE FROM tasks WHERE ended_at >= ?1 AND ended_at < ?2",
            params![from, to],
        )?;
        tx.execute(
            "DELETE FROM domain_history WHERE ended_at >= ?1 AND ended_at < ?2",
            params![from, to],
        )?;
        tx.execute(
            "DELETE FROM metrics WHERE start < ?2 AND end > ?1",
            params![from, to],
        )?;
        tx.execute(
            "DELETE FROM analytics WHERE start < ?2 AND start + 900 > ?1",
            params![from, to],
        )?;
        vacuum(&tx)?;
        tx.commit()?;
        self.checkpoint();
        Ok(())
    }

    pub fn totals(&self, range: Span) -> Result<Metrics> {
        rollup::totals(&self.conn, range)
    }

    fn check_wal_budget(&self, max_pages: i64) -> Result<()> {
        let mut wal_path = self.path.as_os_str().to_os_string();
        wal_path.push("-wal");
        let wal = Path::new(&wal_path);
        if wal.metadata().is_ok_and(|metadata| {
            metadata.len() as i64
                > max_pages * pragma_i64(&self.conn, "page_size").unwrap_or(4096) / 4
        }) {
            let (logged, checkpointed): (i64, i64) =
                self.conn
                    .query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |row| {
                        Ok((row.get(1)?, row.get(2)?))
                    })?;
            ensure!(
                logged == checkpointed,
                "statistics WAL reached its size budget while a reader is active"
            );
            self.checkpoint();
        }
        Ok(())
    }

    fn checkpoint(&self) {
        // An active reader can delay truncation. The committed data stays durable.
        let _ = self
            .conn
            .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()));
    }
}

fn now() -> Result<i64> {
    Ok(SystemTime::now()
        .duration_since(UNIX_EPOCH)?
        .as_secs()
        .try_into()?)
}

fn initialize(conn: &mut Connection) -> Result<()> {
    let version = schema_version(conn)?;
    if version == 0 {
        conn.pragma_update(None, "auto_vacuum", "INCREMENTAL")?;
    } else {
        check_version(version)?;
    }
    let mode: String = conn.query_row("PRAGMA journal_mode = WAL", [], |row| row.get(0))?;
    ensure!(
        mode.eq_ignore_ascii_case("wal"),
        "cannot enable statistics database WAL"
    );
    if version == 0 {
        let tx = conn.transaction_with_behavior(Immediate)?;
        match schema_version(&tx)? {
            0 => {
                let objects = tx.query_row("SELECT COUNT(*) FROM sqlite_schema", [], |row| {
                    row.get::<_, i64>(0)
                })?;
                ensure!(objects == 0, "existing database has no BKMSD schema");
                tx.execute_batch(SCHEMA)?;
                tx.execute_batch(analytics::SCHEMA)?;
                tx.pragma_update(None, "user_version", SCHEMA_VERSION)?;
            }
            version => check_version(version)?,
        }
        tx.commit()?;
    }
    Ok(())
}

fn is_busy(error: &anyhow::Error) -> bool {
    matches!(
        error
            .downcast_ref::<rusqlite::Error>()
            .and_then(rusqlite::Error::sqlite_error_code),
        Some(ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked)
    )
}

fn pragma_i64(conn: &Connection, name: &str) -> rusqlite::Result<i64> {
    conn.pragma_query_value(None, name, |row| row.get(0))
}

fn schema_version(conn: &Connection) -> rusqlite::Result<i64> {
    pragma_i64(conn, "user_version")
}

fn check_version(version: i64) -> Result<()> {
    ensure!(
        version == SCHEMA_VERSION,
        "unsupported statistics database schema version {version}"
    );
    Ok(())
}

fn prune(conn: &Connection, retention: Retention, now: i64) -> Result<()> {
    let cutoff = |days: u32| now.saturating_sub(i64::from(days) * DAY);
    let task_cutoff = cutoff(retention.task_days);
    let error_cutoff = cutoff(retention.error_days);
    let domain_cutoff = if retention.domain_days == 0 {
        i64::MAX
    } else {
        cutoff(retention.domain_days)
    };
    conn.execute(
        "INSERT INTO domain_history
         SELECT ended_at, domain, outcome, method, has_error, json_object(
             'method', method, 'outcome', outcome, 'delivered_bytes', data -> '$.delivered_bytes',
             'upstream_bytes', data -> '$.upstream_bytes', 'elapsed_millis', data -> '$.elapsed_millis',
             'retries', data -> '$.retries', 'rate_limits', data -> '$.rate_limits',
             'download', data -> '$.download', 'upload_bytes', data -> '$.upload_bytes',
             'average_bytes_per_sec', data -> '$.average_bytes_per_sec',
             'observation', data -> '$.observation', 'error', data -> '$.error')
         FROM tasks JOIN (
             SELECT id AS expired_id FROM tasks WHERE has_error = 0 AND ended_at < ?1
             UNION ALL SELECT id FROM tasks WHERE has_error = 1 AND ended_at < ?2
         ) ON tasks.id = expired_id WHERE domain IS NOT NULL AND ended_at >= ?3",
        params![task_cutoff, error_cutoff, domain_cutoff],
    )?;
    conn.execute(
        "DELETE FROM tasks WHERE has_error = 0 AND ended_at < ?1",
        [task_cutoff],
    )?;
    conn.execute(
        "DELETE FROM tasks WHERE has_error = 1 AND ended_at < ?1",
        [error_cutoff],
    )?;
    conn.execute(
        "UPDATE tasks SET data = json_set(data, '$.filename', NULL, '$.detailed', 0)
        WHERE has_error = 1 AND ended_at < ?1 AND data ->> '$.detailed' = 1",
        [task_cutoff],
    )?;
    conn.execute(
        "UPDATE tasks SET domain = NULL, data = json_set(data, '$.filename', NULL)
            WHERE domain IS NOT NULL AND ended_at < ?1",
        [domain_cutoff],
    )?;
    conn.execute(
        "DELETE FROM domain_history WHERE ended_at < ?1",
        [domain_cutoff],
    )?;
    Ok(())
}

fn expire_receipts(conn: &Connection, cutoff: i64) -> Result<()> {
    conn.execute("DELETE FROM receipts WHERE issued_at < ?1", [cutoff])?;
    conn.execute(
        "UPDATE state SET receipt_floor = MAX(receipt_floor, ?1) WHERE id = 1",
        [cutoff],
    )?;
    Ok(())
}

fn trim_to_budget(conn: &Connection, max_pages: i64) -> Result<bool> {
    let pages = pragma_i64(conn, "page_count")?;
    if pages <= max_pages {
        return Ok(false);
    }
    // Idempotence metadata must not displace observations under a small budget.
    let receipts: i64 = conn.query_row("SELECT COUNT(*) FROM receipts", [], |row| row.get(0))?;
    if receipts > (max_pages * 4).max(128) {
        let oldest: Option<i64> = conn
            .query_row(
                "SELECT issued_at FROM receipts ORDER BY issued_at LIMIT 1 OFFSET ?1",
                [receipts - (max_pages * 3).max(96)],
                |row| row.get(0),
            )
            .optional()?;
        if let Some(oldest) = oldest {
            expire_receipts(conn, oldest.saturating_add(1))?;
        }
    }
    for delete in [
        "DELETE FROM domain_history WHERE rowid IN
            (SELECT rowid FROM domain_history ORDER BY ended_at LIMIT 128)",
        "DELETE FROM tasks WHERE id IN (SELECT id FROM tasks ORDER BY ended_at, id LIMIT 128)",
        "DELETE FROM analytics WHERE start IN (SELECT DISTINCT start FROM analytics ORDER BY start LIMIT 128)",
        "DELETE FROM metrics WHERE (tier, start) IN
            (SELECT tier, start FROM metrics ORDER BY start LIMIT 128)",
    ] {
        while pages - pragma_i64(conn, "freelist_count")? > max_pages
            && conn.execute(delete, [])? != 0
        {}
    }
    while pages - pragma_i64(conn, "freelist_count")? > max_pages {
        let oldest: Option<i64> = conn.query_row(
            "SELECT MAX(issued_at) FROM (SELECT issued_at FROM receipts ORDER BY issued_at LIMIT 128)",
            [], |row| row.get(0),
        )?;
        let Some(oldest) = oldest else { break };
        expire_receipts(conn, oldest.saturating_add(1))?;
    }
    vacuum(conn)?;
    Ok(true)
}

fn vacuum(conn: &Connection) -> Result<()> {
    let mut stmt = conn.prepare("PRAGMA incremental_vacuum")?;
    let mut rows = stmt.query([])?;
    while rows.next()?.is_some() {}
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::stats::model::{Method, Outcome};

    #[test]
    fn retry_and_clear_keep_unrelated_late_traffic_once() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().canonicalize().unwrap().join("traffic.sqlite3");
        let mut first = Store::writer(&path, 8).unwrap();
        let mut second = Store::writer(&path, 8).unwrap();
        let at = now().unwrap().div_euclid(900) * 900 - 1800;
        let mut batch = first
            .batch(first.generation().unwrap(), Retention::default())
            .unwrap();
        batch.metrics = vec![
            MetricSample {
                since_millis: at * 1000,
                at_millis: at * 1000,
                delta: Metrics {
                    upstream_bytes: 7,
                    ..Default::default()
                },
            },
            MetricSample {
                since_millis: (at + 900) * 1000,
                at_millis: (at + 900) * 1000,
                delta: Metrics {
                    upstream_bytes: 13,
                    ..Default::default()
                },
            },
        ];
        batch.tasks = vec![
            TaskRecord {
                started_at: at - 1,
                ended_at: at,
                domain: Some("removed.example".into()),
                download: true,
                detailed: true,
                ..Default::default()
            },
            TaskRecord {
                started_at: at + 899,
                ended_at: at + 900,
                domain: Some("retained.example".into()),
                download: true,
                detailed: true,
                ..Default::default()
            },
        ];
        second
            .clear(Span {
                from: Some(at),
                to: Some(at + 900),
            })
            .unwrap();
        assert_eq!(first.write(&batch).unwrap(), WriteOutcome::Applied);
        assert_eq!(first.write(&batch).unwrap(), WriteOutcome::Duplicate);
        let late = first.history(&Filter::default()).unwrap();
        assert_eq!(late.len(), 1);
        assert_eq!(late[0].domain.as_deref(), Some("retained.example"));
        assert_eq!(first.totals(Span::default()).unwrap().upstream_bytes, 13);
    }

    #[test]
    fn basic_mode_persists_aggregate_observations_without_task_rows() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().canonicalize().unwrap().join("traffic.sqlite3");
        let mut db = Store::writer(&path, 8).unwrap();
        let mut batch = db.batch(0, Retention::default()).unwrap();
        let at = now().unwrap();
        batch.tasks = vec![TaskRecord {
            started_at: at,
            ended_at: at,
            method: Method::Segmented,
            outcome: Outcome::Completed,
            download: true,
            ..Default::default()
        }];
        db.write(&batch).unwrap();
        assert!(db.history(&Filter::default()).unwrap().is_empty());
        let acceleration = db.acceleration(&Filter::default()).unwrap();
        assert_eq!(acceleration.totals.accelerated_downloads, 1);
    }
}
