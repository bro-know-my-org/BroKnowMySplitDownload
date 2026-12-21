use super::{
    config::Settings,
    dates::{Period, display},
    ipc, labels,
    model::{Method, Metrics, Outcome, Snapshot, TaskRecord, VERSION},
    paths,
    store::{Filter, Retention, Sort, Store},
    tui,
};
use crate::i18n::{I18n, Language};
use anyhow::{Context, Result, ensure};

use chrono::NaiveDate;
use clap::{Args, Subcommand, ValueEnum};
use serde::Serialize;
use serde_json::{Value, json};
use std::{
    io::{self, BufRead, IsTerminal, Write},
    path::{Path, PathBuf},
};

#[derive(Args)]
pub struct Options {
    #[arg(long, global = true)]
    json: bool,
    /// First local calendar date (inclusive).
    #[arg(long, global = true)]
    from: Option<NaiveDate>,
    /// Last local calendar date (inclusive).
    #[arg(long, global = true)]
    to: Option<NaiveDate>,
    #[arg(long, global = true)]
    domain: Option<String>,
    #[arg(long, global = true, alias = "top", value_parser = clap::value_parser!(u32).range(1..=1000))]
    limit: Option<u32>,
    #[arg(long, global = true, value_enum)]
    sort: Option<Sort>,
    #[arg(long, global = true, value_enum, conflicts_with = "failed")]
    outcome: Option<Outcome>,
    #[arg(long, global = true, value_enum, conflicts_with = "accelerated")]
    method: Option<Method>,
    #[arg(long, global = true)]
    accelerated: bool,
    #[arg(long, global = true)]
    failed: bool,
    #[command(subcommand)]
    command: Option<Query>,
}

#[derive(Subcommand)]
enum Query {
    Session,
    Today,
    Yesterday,
    Week,
    Month,
    Year,
    Total,
    Live {
        /// Stream observations at the configured sampling interval.
        #[arg(long)]
        watch: bool,
    },
    Domains,
    History,
    Errors,
    Acceleration,
    Export {
        #[arg(long, value_enum)]
        format: Format,
        #[arg(long, value_enum, default_value = "totals")]
        dataset: Dataset,
    },
    Clear {
        /// Confirm removal for non-interactive use.
        #[arg(long)]
        yes: bool,
    },
}

#[derive(Clone, Copy, ValueEnum)]
enum Format {
    Csv,
    Json,
}

#[derive(Clone, Copy, ValueEnum)]
enum Dataset {
    Totals,
    Domains,
    History,
    Errors,
    Acceleration,
}

pub async fn run(options: Options, settings: Settings, i18n: I18n) -> Result<()> {
    let root = paths::root(&settings, i18n)?;
    let command = options.command.unwrap_or(Query::Today);
    if matches!(command, Query::Session | Query::Live { .. }) {
        ensure!(
            options.from.is_none()
                && options.to.is_none()
                && options.domain.is_none()
                && options.outcome.is_none()
                && options.method.is_none()
                && !options.failed
                && !options.accelerated
                && options.limit.is_none()
                && options.sort.is_none(),
            "{}",
            i18n.text("cli.stats.live.history_filters")
        );
        let watch = matches!(command, Query::Live { watch: true });
        let session = matches!(command, Query::Session);
        loop {
            let live = discover_all(&root, i18n).await?;
            if options.json {
                let warnings: Vec<_> = live.issues.iter().map(ipc::DiscoveryIssue::label).collect();
                output_document(
                    json!({"schema_version": VERSION, "kind": if session { "session" } else { "live" },
                    "data": live.snapshots, "warnings": warnings,
                    "ipc_state": ipc_state(live.snapshots.len(), warnings.len())}),
                )?;
            } else {
                print_live(&live.snapshots, session, !live.issues.is_empty(), i18n)?;
                print_ipc_warnings(&live.issues, i18n);
            }
            if !watch {
                return Ok(());
            }
            tokio::select! {
                _ = tokio::signal::ctrl_c() => return Ok(()),
                _ = tokio::time::sleep(std::time::Duration::from_secs(settings.sample_secs)) => {}
            }
        }
    }
    let period = match command {
        Query::Today => Period::Today,
        Query::Yesterday => Period::Yesterday,
        Query::Week => Period::Week,
        Query::Month => Period::Month,
        Query::Year => Period::Year,
        _ => Period::Total,
    };
    let range = period.range(options.from, options.to, i18n)?;
    if let Query::Clear { yes } = command {
        ensure!(
            options.domain.is_none()
                && options.outcome.is_none()
                && options.method.is_none()
                && !options.failed
                && !options.accelerated
                && options.limit.is_none()
                && options.sort.is_none(),
            "{}",
            i18n.text("cli.stats.clear.filters")
        );
        if !yes {
            ensure!(
                io::stdin().is_terminal() && !options.json,
                "{}",
                i18n.text("cli.stats.clear.required")
            );
            eprint!("{}", i18n.text("cli.stats.clear.confirm"));
            io::stderr().flush()?;
            let mut answer = String::new();
            io::stdin().lock().read_line(&mut answer)?;
            ensure!(
                answer.trim() == "yes",
                "{}",
                i18n.text("cli.stats.clear.rejected")
            );
        }
        let cleared = tokio::task::spawn_blocking(move || -> Result<bool> {
            if !paths::prepare(&root, false, i18n)? || !root.join(paths::DATABASE).exists() {
                return Ok(false);
            }
            Store::writer(
                &root.canonicalize()?.join(paths::DATABASE),
                settings.max_db_mib,
            )?
            .clear(range)?;
            Ok(true)
        })
        .await??;
        if options.json {
            return output_json("clear", json!({"cleared": cleared}));
        }
        println!(
            "{}",
            i18n.text(if cleared {
                "cli.stats.clear.done"
            } else {
                "cli.stats.clear.empty"
            })
        );
        return Ok(());
    }
    let domain = options
        .domain
        .as_deref()
        .map(|host| {
            super::config::normalize_host(host).context(i18n.text("cli.stats.invalid_domain"))
        })
        .transpose()?;
    let mut filter = Filter {
        range,
        domain,
        outcome: if options.failed {
            Some(Outcome::Failed)
        } else {
            options.outcome
        },
        method: if options.accelerated {
            Some(Method::Segmented)
        } else {
            options.method
        },
        limit: options.limit.unwrap_or(50) as usize,
        sort: options.sort.unwrap_or_default(),
        errors_only: false,
        retention: retention(&settings),
    };
    let (dataset, export) = match command {
        Query::Domains => (Dataset::Domains, None),
        Query::History => (Dataset::History, None),
        Query::Errors => (Dataset::Errors, None),
        Query::Acceleration => (Dataset::Acceleration, None),
        Query::Export { format, dataset } => (dataset, Some(format)),
        _ => (Dataset::Totals, None),
    };
    if matches!(dataset, Dataset::Domains) && options.sort.is_none() {
        filter.sort = Sort::Largest;
    }
    if matches!(dataset, Dataset::Totals | Dataset::Acceleration) {
        ensure!(
            options.limit.is_none() && options.sort.is_none(),
            "{}",
            i18n.text("cli.stats.row_options")
        );
    }
    if matches!(dataset, Dataset::Totals) {
        ensure!(
            filter.domain.is_none() && filter.outcome.is_none() && filter.method.is_none(),
            "{}",
            i18n.text("cli.stats.task_filters")
        );
    }
    if let Some(format) = export
        && matches!(
            dataset,
            Dataset::History | Dataset::Errors | Dataset::Domains
        )
    {
        filter.errors_only = matches!(dataset, Dataset::Errors);
        if options.limit.is_none() {
            filter.limit = usize::MAX;
        }
        return tokio::task::spawn_blocking(move || {
            export_rows(&root, dataset, format, &filter, i18n)
        })
        .await?;
    }
    let data = tokio::task::spawn_blocking(move || {
        let store = reader(&root, i18n)?;
        query(store.as_ref(), dataset, &mut filter)
    })
    .await??;
    match export {
        Some(Format::Csv) => output_csv(dataset, data),
        Some(Format::Json) => output_json(dataset.name(), data),
        None if options.json => output_json(dataset.name(), data),
        None => print_data(dataset, data, i18n),
    }
}

impl Dataset {
    fn name(self) -> &'static str {
        match self {
            Self::Totals => "totals",
            Self::Domains => "domains",
            Self::History => "history",
            Self::Errors => "errors",
            Self::Acceleration => "acceleration",
        }
    }
}

fn query(store: Option<&Store>, dataset: Dataset, filter: &mut Filter) -> Result<Value> {
    let response = match dataset {
        Dataset::Totals => json!({
            "from_utc": filter.range.from, "to_utc": filter.range.to,
            "metrics": store.map(|db| db.totals(filter.range)).transpose()?.unwrap_or_default()
        }),
        Dataset::Domains => json!(
            store
                .map(|db| db.domains(filter))
                .transpose()?
                .unwrap_or_default()
        ),
        Dataset::History | Dataset::Errors => {
            filter.errors_only = matches!(dataset, Dataset::Errors);
            json!(
                store
                    .map(|db| db.history(filter))
                    .transpose()?
                    .unwrap_or_default()
            )
        }
        Dataset::Acceleration => json!(
            store
                .map(|db| db.acceleration(filter))
                .transpose()?
                .unwrap_or_default()
        ),
    };
    Ok(response)
}

fn reader(root: &Path, i18n: I18n) -> Result<Option<Store>> {
    if paths::prepare(root, false, i18n)? {
        Store::reader(&root.canonicalize()?.join(paths::DATABASE))
            .context(i18n.text("cli.stats.unreadable_database"))
    } else {
        Ok(None)
    }
}

async fn discover_all(root: &Path, i18n: I18n) -> Result<ipc::Discovery> {
    let root = root.to_path_buf();
    let check = root.clone();
    if !tokio::task::spawn_blocking(move || paths::prepare_dir(&check, false, i18n)).await?? {
        return Ok(ipc::Discovery::default());
    }
    let mut discovery = ipc::discover_with_diagnostics(&root).await;
    discovery.snapshots.retain(|instance| {
        instance.listen.is_some() || instance.entry == super::model::Entry::Download
    });
    discovery.snapshots.sort_by_key(|instance| instance.pid);
    Ok(discovery)
}

pub fn output_json(kind: &str, data: impl Serialize) -> Result<()> {
    output_document(json!({"schema_version": VERSION, "kind": kind, "data": data}))
}

fn output_document(record: Value) -> Result<()> {
    let mut out = io::stdout().lock();
    serde_json::to_writer(&mut out, &record)?;
    writeln!(out)?;
    Ok(())
}

fn ipc_state(instances: usize, warnings: usize) -> &'static str {
    match (instances == 0, warnings == 0) {
        (true, true) => "offline",
        (true, false) => "unavailable",
        (false, true) => "online",
        (false, false) => "partial",
    }
}

pub async fn status(settings: Settings, json: bool, i18n: I18n) -> Result<()> {
    let root = paths::root(&settings, i18n)?;
    let discovery = discover_all(&root, i18n).await?;
    let live = discovery.snapshots;
    let database = tokio::task::spawn_blocking(move || database_info(&root)).await?;
    let online = live.iter().any(|instance| instance.listen.is_some());
    if json {
        let warnings: Vec<_> = discovery
            .issues
            .iter()
            .map(ipc::DiscoveryIssue::label)
            .collect();
        return output_json(
            "status",
            json!({
                "version": env!("CARGO_PKG_VERSION"), "online": online,
                "instances": live, "database": database, "configured_mode": settings.mode, "ipc_warnings": warnings,
            "ipc_state": ipc_state(live.len(), warnings.len())
            }),
        );
    }
    print_live(&live, false, !discovery.issues.is_empty(), i18n)?;
    println!(
        "{}",
        i18n.format(
            "cli.status.database",
            &[
                ("state", &i18n.text(database_state_key(database.state))),
                ("size", &bytes(database.bytes)),
                ("mode", &labels::mode(i18n, settings.mode)),
            ]
        )
    );
    print_ipc_warnings(&discovery.issues, i18n);
    Ok(())
}

pub(super) fn ipc_issue_label(issue: ipc::DiscoveryIssue, i18n: I18n) -> &'static str {
    use ipc::DiscoveryIssue::*;
    i18n.text(match issue {
        Incompatible => "cli.stats.ipc.incompatible",
        Invalid => "cli.stats.ipc.invalid",
        TooLarge => "cli.stats.ipc.too_large",
        TimedOut => "cli.stats.ipc.timed_out",
        Unavailable(_) => "cli.stats.ipc.unavailable",
    })
}

fn print_ipc_warnings(issues: &[ipc::DiscoveryIssue], i18n: I18n) {
    for &issue in issues {
        eprintln!(
            "{}",
            i18n.format(
                "cli.stats.ipc.warning",
                &[("warning", &ipc_issue_label(issue, i18n))]
            )
        );
    }
}

pub(super) fn database_state_key(state: &'static str) -> &'static str {
    match state {
        "ready" => "cli.status.database_ready",
        "absent" => "cli.status.database_absent",
        "unavailable" => "cli.status.database_unavailable",
        _ => state,
    }
}

#[derive(Debug, Serialize)]
pub struct DatabaseInfo {
    pub state: &'static str,
    pub bytes: u64,
}

pub fn database_info(root: &Path) -> DatabaseInfo {
    let state = match paths::prepare(root, false, I18n::default()).and_then(|exists| {
        if exists {
            Store::inspect(&root.canonicalize()?.join(paths::DATABASE))
        } else {
            Ok(false)
        }
    }) {
        Ok(true) => "ready",
        Ok(false) => "absent",
        Err(_) => "unavailable",
    };
    DatabaseInfo {
        state,
        bytes: database_size(root),
    }
}

fn database_size(root: &Path) -> u64 {
    [
        paths::DATABASE,
        "traffic.sqlite3-wal",
        "traffic.sqlite3-shm",
    ]
    .iter()
    .filter_map(|name| root.join(name).symlink_metadata().ok())
    .filter(|metadata| metadata.is_file())
    .map(|metadata| metadata.len())
    .sum()
}

fn print_live(instances: &[Snapshot], session: bool, unavailable: bool, i18n: I18n) -> Result<()> {
    let mut out = io::stdout().lock();
    if instances.is_empty() {
        writeln!(
            out,
            "{}",
            i18n.text(if unavailable {
                "cli.stats.live.unavailable"
            } else {
                "cli.stats.live.offline"
            })
        )?;
    }
    for instance in instances {
        writeln!(
            out,
            "{}",
            i18n.format(
                "cli.stats.live.instance",
                &[
                    ("entry", &labels::entry(i18n, instance.entry)),
                    (
                        "listen",
                        &instance
                            .listen
                            .map(|addr| addr.to_string())
                            .unwrap_or_default()
                    ),
                    ("pid", &instance.pid),
                    ("uptime", &instance.uptime_secs),
                    ("mode", &labels::mode(i18n, instance.mode)),
                ]
            )
        )?;
        if session {
            print_metrics(&mut out, instance.metrics, i18n)?;
        } else {
            writeln!(
                out,
                "{}",
                i18n.format(
                    "cli.stats.live.speed",
                    &[
                        ("download", &bytes(instance.speed.download_bytes_per_sec)),
                        ("upload", &bytes(instance.speed.upload_bytes_per_sec)),
                        (
                            "peak_download",
                            &bytes(instance.peak_download_bytes_per_sec)
                        ),
                        ("peak_upload", &bytes(instance.peak_upload_bytes_per_sec)),
                        ("tasks", &instance.active_tasks),
                        ("connections", &instance.active_connections),
                    ]
                )
            )?;
        }
    }
    Ok(())
}

fn print_data(dataset: Dataset, data: Value, i18n: I18n) -> Result<()> {
    let mut out = io::stdout().lock();
    match dataset {
        Dataset::Totals => print_metrics(
            &mut out,
            serde_json::from_value(data["metrics"].clone())?,
            i18n,
        )?,
        Dataset::History | Dataset::Errors => {
            let records: Vec<TaskRecord> = serde_json::from_value(data)?;
            if records.is_empty() {
                writeln!(out, "{}", i18n.text("cli.stats.history.empty"))?;
            }
            let label_width = if i18n.language() == Language::Zh {
                10
            } else {
                0
            };
            for task in records {
                writeln!(
                    out,
                    "{}  {}  {}  {:>11}  {:>11}/s  {:.2}s  {}{}{}",
                    display(task.ended_at),
                    pad_right(labels::outcome(i18n, task.outcome), label_width),
                    pad_right(labels::method(i18n, task.method), label_width),
                    bytes(task.delivered_bytes),
                    bytes(task.average_bytes_per_sec),
                    task.elapsed_millis as f64 / 1000.0,
                    task.domain.as_deref().unwrap_or("—"),
                    task.filename
                        .as_deref()
                        .map(|name| format!(" / {name}"))
                        .unwrap_or_default(),
                    task.error
                        .map(|error| format!("  {}", labels::error(i18n, error)))
                        .unwrap_or_default()
                )?;
                if let Some(reason) = task.observation.reason {
                    writeln!(out, "  {}", labels::history_reason(i18n, reason))?;
                }
            }
        }
        Dataset::Domains => {
            let rows = data
                .as_array()
                .context(i18n.text("cli.stats.domains.invalid"))?;
            if rows.is_empty() {
                writeln!(out, "{}", i18n.text("cli.stats.domains.empty"))?;
            }
            for row in rows {
                let totals = &row["totals"];
                writeln!(
                    out,
                    "{} ↓ {:>11} ↑ {:>11}  {}",
                    pad_right(row["domain"].as_str().unwrap_or_default(), 30),
                    bytes(totals["delivered_bytes"].as_u64().unwrap_or_default()),
                    bytes(totals["upload_bytes"].as_u64().unwrap_or_default()),
                    i18n.format(
                        "cli.stats.domains.counts",
                        &[
                            ("requests", &totals["requests"]),
                            ("downloads", &totals["tasks"]),
                            ("retries", &totals["retries"]),
                            ("limited", &totals["rate_limits"]),
                        ]
                    )
                )?;
            }
        }
        Dataset::Acceleration => {
            let no_baseline = data["estimate"].is_null();
            writeln!(out, "{}", i18n.text("cli.stats.acceleration.heading"))?;
            let display = if i18n.language() == Language::En {
                data
            } else {
                localize_acceleration("", data, i18n)
            };
            serde_json::to_writer_pretty(&mut out, &display)?;
            writeln!(out)?;
            if no_baseline {
                writeln!(out, "{}", i18n.text("cli.stats.acceleration.no_baseline"))?;
            }
        }
    }
    Ok(())
}

fn pad_right(text: &str, width: usize) -> String {
    let padding = width.saturating_sub(ratatui::text::Span::raw(text).width());
    format!("{text}{:padding$}", "")
}

fn localize_acceleration(section: &str, value: Value, i18n: I18n) -> Value {
    match value {
        Value::Object(fields) => Value::Object(
            fields
                .into_iter()
                .map(|(key, value)| {
                    let label = match section {
                        "methods" => serde_json::from_value(Value::String(key.clone()))
                            .map(|method| labels::method(i18n, method))
                            .unwrap_or(&key),
                        "outcomes" => serde_json::from_value(Value::String(key.clone()))
                            .map(|outcome| labels::outcome(i18n, outcome))
                            .unwrap_or(&key),
                        "errors" => serde_json::from_value(Value::String(key.clone()))
                            .map(|error| labels::error(i18n, error))
                            .unwrap_or(&key),
                        _ => acceleration_label(&key, i18n),
                    };
                    (label.to_owned(), localize_acceleration(&key, value, i18n))
                })
                .collect(),
        ),
        Value::Array(mut reasons) if section == "reasons" => {
            for item in &mut reasons {
                if let Ok(reason) = serde_json::from_value(item[0].clone()) {
                    item[0] = Value::String(labels::reason(i18n, reason).to_owned());
                }
            }
            Value::Array(reasons)
        }
        _ => value,
    }
}

fn acceleration_label(field: &str, i18n: I18n) -> &str {
    i18n.text(match field {
        "totals" => "cli.stats.acceleration.totals",
        "methods" => "cli.stats.acceleration.methods",
        "errors" => "cli.stats.acceleration.errors",
        "reasons" => "cli.stats.acceleration.reasons",
        "peak_concurrency" => "cli.stats.acceleration.peak_concurrency",
        "estimate" => "cli.stats.acceleration.estimate",
        "requests" => "cli.stats.metrics.requests",
        "upload_bytes" => "cli.stats.acceleration.upload_bytes",
        "accelerated_downloads" => "cli.stats.acceleration.accelerated_downloads",
        "tasks" => "cli.stats.acceleration.tasks",
        "delivered_bytes" => "cli.stats.acceleration.delivered_bytes",
        "upstream_bytes" => "cli.stats.metrics.upstream_bytes",
        "elapsed_millis" => "cli.stats.acceleration.elapsed_millis",
        "retries" => "cli.stats.acceleration.retries",
        "rate_limits" => "cli.stats.metrics.rate_limits",
        "outcomes" => "cli.stats.acceleration.outcomes",
        "samples" => "cli.stats.acceleration.samples",
        "baseline_bytes_per_sec" => "cli.stats.acceleration.baseline_bytes_per_sec",
        "actual_bytes_per_sec" => "cli.stats.acceleration.actual_bytes_per_sec",
        "speedup" => "cli.stats.acceleration.speedup",
        "saved_seconds" => "cli.stats.acceleration.saved_seconds",
        _ => return field,
    })
}

fn metric_label(name: &str, i18n: I18n) -> &str {
    i18n.text(match name {
        "upstream_bytes" => "cli.stats.metrics.upstream_bytes",
        "upstream_upload_bytes" => "cli.stats.metrics.upstream_upload_bytes",
        "client_received_bytes" => "cli.stats.metrics.client_received_bytes",
        "client_sent_bytes" => "cli.stats.metrics.client_sent_bytes",
        "file_written_bytes" => "cli.stats.metrics.file_written_bytes",
        "stream_bytes" => "cli.stats.metrics.stream_bytes",
        "segment_bytes" => "cli.stats.metrics.segment_bytes",
        "probe_bytes" => "cli.stats.metrics.probe_bytes",
        "retry_bytes" => "cli.stats.metrics.retry_bytes",
        "discarded_segment_bytes" => "cli.stats.metrics.discarded_segment_bytes",
        "tunnel_download_bytes" => "cli.stats.metrics.tunnel_download_bytes",
        "tunnel_upload_bytes" => "cli.stats.metrics.tunnel_upload_bytes",
        "cache_hit_bytes" => "cli.stats.metrics.cache_hit_bytes",
        "cache_write_bytes" => "cli.stats.metrics.cache_write_bytes",
        "shared_bytes" => "cli.stats.metrics.shared_bytes",
        "requests" => "cli.stats.metrics.requests",
        "logical_requests" => "cli.stats.metrics.logical_requests",
        "segment_requests" => "cli.stats.metrics.segment_requests",
        "probe_requests" => "cli.stats.metrics.probe_requests",
        "retry_requests" => "cli.stats.metrics.retry_requests",
        "rate_limits" => "cli.stats.metrics.rate_limits",
        "started_tasks" => "cli.stats.metrics.started_tasks",
        "completed_tasks" => "cli.stats.metrics.completed_tasks",
        "failed_tasks" => "cli.stats.metrics.failed_tasks",
        "cancelled_tasks" => "cli.stats.metrics.cancelled_tasks",
        "accelerated_tasks" => "cli.stats.metrics.accelerated_tasks",
        "tunnels" => "cli.stats.metrics.tunnels",
        "errors" => "cli.stats.metrics.errors",
        "dropped_records" => "cli.stats.metrics.dropped_records",
        _ => return name,
    })
}

fn print_metrics(out: &mut impl Write, metrics: Metrics, i18n: I18n) -> Result<()> {
    for (name, value) in serde_json::to_value(metrics)?
        .as_object()
        .context(i18n.text("cli.stats.metrics.invalid"))?
    {
        let count = value.as_u64().unwrap_or_default();
        let value = if name.ends_with("_bytes") {
            bytes(count)
        } else {
            count.to_string()
        };
        writeln!(
            out,
            "{}  {value:>13}",
            pad_right(metric_label(name, i18n), 27)
        )?;
    }
    Ok(())
}

pub fn bytes(count: u64) -> String {
    const UNITS: [&str; 7] = ["B", "KiB", "MiB", "GiB", "TiB", "PiB", "EiB"];
    let mut value = count as f64;
    for unit in UNITS {
        if value < 1024.0 || unit == "EiB" {
            return if unit == "B" {
                format!("{count} B")
            } else {
                format!("{value:.2} {unit}")
            };
        }
        value /= 1024.0;
    }
    unreachable!()
}

fn columns(dataset: Dataset) -> &'static [&'static str] {
    match dataset {
        Dataset::Totals => &["from_utc", "to_utc", "metrics"],
        Dataset::Domains => &["domain", "totals"],
        Dataset::History | Dataset::Errors => &[
            "started_at",
            "ended_at",
            "domain",
            "filename",
            "entry",
            "method",
            "outcome",
            "error",
            "download",
            "detailed",
            "started_at_millis",
            "size_bytes",
            "object_bytes",
            "delivered_bytes",
            "extra_bytes",
            "resumed_bytes",
            "elapsed_millis",
            "average_bytes_per_sec",
            "peak_bytes_per_sec",
            "upstream_bytes",
            "upload_bytes",
            "retries",
            "rate_limits",
            "observation",
        ],
        Dataset::Acceleration => &[
            "totals",
            "methods",
            "errors",
            "reasons",
            "peak_concurrency",
            "estimate",
        ],
    }
}

fn csv_header(out: &mut impl Write, dataset: Dataset) -> Result<()> {
    write!(out, "schema_version,dataset")?;
    for column in columns(dataset) {
        write!(out, ",{column}")?;
    }
    writeln!(out)?;
    Ok(())
}

fn csv_row(out: &mut impl Write, dataset: Dataset, record: &Value) -> Result<()> {
    write!(out, "{VERSION},{}", dataset.name())?;
    for &key in columns(dataset) {
        let value = match &record[key] {
            Value::Null => String::new(),
            Value::String(value) if value.starts_with(['=', '+', '-', '@', '\t', '\r']) => {
                format!("'{value}")
            }
            Value::String(value) => value.clone(),
            value => value.to_string(),
        };
        write!(out, ",\"{}\"", value.replace('"', "\"\""))?;
    }
    writeln!(out)?;
    Ok(())
}

fn output_csv(dataset: Dataset, data: Value) -> Result<()> {
    let mut out = io::stdout().lock();
    csv_header(&mut out, dataset)?;
    match data {
        Value::Array(rows) => {
            for row in &rows {
                csv_row(&mut out, dataset, row)?;
            }
        }
        row => csv_row(&mut out, dataset, &row)?,
    }
    Ok(())
}

fn export_rows(
    root: &Path,
    dataset: Dataset,
    format: Format,
    filter: &Filter,
    i18n: I18n,
) -> Result<()> {
    let store = reader(root, i18n)?;
    let mut out = io::stdout().lock();
    match format {
        Format::Json => write!(
            out,
            "{{\"schema_version\":{VERSION},\"kind\":\"{}\",\"data\":[",
            dataset.name()
        )?,
        Format::Csv => csv_header(&mut out, dataset)?,
    }
    if let Some(store) = store {
        let mut first = true;
        let mut emit = |row: Value| -> Result<()> {
            match format {
                Format::Csv => csv_row(&mut out, dataset, &row),
                Format::Json => {
                    if !first {
                        write!(out, ",")?;
                    }
                    first = false;
                    serde_json::to_writer(&mut out, &row)?;
                    Ok(())
                }
            }
        };
        match dataset {
            Dataset::Domains => {
                store.domains_each(filter, |row| emit(serde_json::to_value(row)?))?
            }
            Dataset::History | Dataset::Errors => {
                store.history_each(filter, |row| emit(serde_json::to_value(row)?))?
            }
            _ => unreachable!(),
        }
    }
    if matches!(format, Format::Json) {
        writeln!(out, "]}}")?;
    }
    Ok(())
}

fn retention(settings: &Settings) -> Retention {
    Retention {
        task_days: settings.history_days,
        error_days: settings.error_days,
        domain_days: settings.domain_days,
    }
}

pub async fn tui(
    settings: Settings,
    refresh_secs: Option<u64>,
    ca_dir: Option<PathBuf>,
    i18n: I18n,
) -> Result<()> {
    use super::tui::{AccelerationView, Data, DomainView, Page};
    let root = paths::root(&settings, i18n)?;
    let retention = retention(&settings);
    tui::run(
        refresh_secs.unwrap_or(settings.sample_secs),
        async |page, refresh_history| {
            let (live, live_warning) = match discover_all(&root, i18n).await {
                Ok(discovery) => (discovery.snapshots, !discovery.issues.is_empty()),
                Err(_) => (Vec::new(), true),
            };
            if refresh_history && page != Page::Active {
                let root = root.clone();
                let mode = settings.mode;
                let ca_dir = ca_dir.clone();
                let sample = settings.sample_secs;
                let flush = settings.flush_secs;
                let historical = tokio::task::spawn_blocking(move || -> Result<_> {
                    let mut data = Data::default();
                    let stored = reader(&root, i18n);
                    if page == Page::Service {
                        let database = match &stored {
                            Ok(Some(_)) => "ready",
                            Ok(None) => "absent",
                            Err(_) => "unavailable",
                        };
                        data.service = vec![
                            ("Version".into(), env!("CARGO_PKG_VERSION").into()),
                            ("Configured statistics mode".into(), format!("{mode:?}")),
                            (
                                "Database".into(),
                                format!("{} · {}", database, bytes(database_size(&root))),
                            ),
                            (
                                "Statistics sampling".into(),
                                format!("{sample}s · SQLite flush {flush}s"),
                            ),
                        ];
                        data.service
                            .extend(super::doctor::ca_summary(ca_dir).into_iter().map(|check| {
                                let (label, message) = check.render(i18n);
                                (label.to_owned(), message)
                            }));
                        return Ok(data);
                    }
                    let Some(store) = stored? else {
                        return Ok(data);
                    };
                    let mut filter = Filter {
                        limit: 300,
                        retention,
                        ..Default::default()
                    };
                    match page {
                        Page::Overview => {
                            data.today = store.totals(Period::Today.range(None, None, i18n)?)?;
                            data.total = store.totals(Period::Total.range(None, None, i18n)?)?;
                        }
                        Page::History => data.history = store.history(&filter)?,
                        Page::Errors => {
                            filter.errors_only = true;
                            data.errors = store.history(&filter)?;
                        }
                        Page::Domains => {
                            filter.sort = Sort::Largest;
                            data.domains = store
                                .domains(&filter)?
                                .into_iter()
                                .map(|row| DomainView {
                                    domain: row.domain,
                                    download_bytes: row.totals.delivered_bytes,
                                    upload_bytes: row.totals.upload_bytes,
                                    requests: row.totals.requests,
                                    downloads: row.totals.tasks,
                                    accelerated_downloads: row.totals.accelerated_downloads,
                                    retries: row.totals.retries,
                                    rate_limits: row.totals.rate_limits,
                                })
                                .collect()
                        }
                        Page::Acceleration => {
                            let metrics = store.totals(filter.range)?;
                            let analysis = store.acceleration(&filter)?;
                            let segmented = analysis.methods.get("segmented");
                            data.acceleration = AccelerationView {
                                segmented_bytes: metrics.segment_bytes,
                                stream_bytes: metrics.stream_bytes,
                                segmented_tasks: segmented.map_or(0, |data| data.tasks),
                                completed_segmented_tasks: segmented
                                    .and_then(|data| data.outcomes.get("completed"))
                                    .copied()
                                    .unwrap_or(0),
                                probe_bytes: metrics.probe_bytes,
                                retry_bytes: metrics.retry_bytes,
                                discarded_segment_bytes: metrics.discarded_segment_bytes,
                                peak_concurrency: analysis.peak_concurrency,
                                reasons: analysis.reasons,
                                estimate: analysis.estimate.map(|estimate| {
                                    super::tui::AccelerationEstimate {
                                        samples: estimate.samples,
                                        baseline_bytes_per_sec: estimate.baseline_bytes_per_sec,
                                        actual_bytes_per_sec: estimate.actual_bytes_per_sec,
                                        speedup: estimate.speedup,
                                        saved_seconds: estimate.saved_seconds,
                                    }
                                }),
                            };
                        }
                        Page::Active | Page::Service => {}
                    }
                    Ok(data)
                })
                .await;
                let mut data = match historical {
                    Ok(Ok(data)) => data,
                    _ => Data {
                        history_warning: true,
                        ..Data::default()
                    },
                };
                data.live = live;
                data.live_warning = live_warning;
                Ok(data)
            } else {
                Ok(Data {
                    live,
                    live_warning,
                    ..Data::default()
                })
            }
        },
    )
    .await
}
