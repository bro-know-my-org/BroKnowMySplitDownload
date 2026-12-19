use super::{
    config::Settings,
    dates::{Period, display},
    ipc,
    model::{Method, Metrics, Outcome, Snapshot, TaskRecord, VERSION},
    paths,
    store::{Filter, Retention, Sort, Store},
};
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

pub async fn run(options: Options, settings: Settings) -> Result<()> {
    let root = paths::root(&settings)?;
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
            "session and live do not support history filters"
        );
        let watch = matches!(command, Query::Live { watch: true });
        let session = matches!(command, Query::Session);
        loop {
            let live = discover_all(&root).await?;
            let warnings: Vec<_> = live.issues.iter().map(ipc::DiscoveryIssue::label).collect();
            if options.json {
                output_document(
                    json!({"schema_version": VERSION, "kind": if session { "session" } else { "live" },
                    "data": live.snapshots, "warnings": warnings,
                    "ipc_state": ipc_state(live.snapshots.len(), warnings.len())}),
                )?;
            } else {
                print_live(&live.snapshots, session, !warnings.is_empty())?;
                for warning in &warnings {
                    eprintln!("Stats IPC: {warning}");
                }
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
    let range = period.range(options.from, options.to)?;
    if let Query::Clear { yes } = command {
        ensure!(
            options.domain.is_none()
                && options.outcome.is_none()
                && options.method.is_none()
                && !options.failed
                && !options.accelerated
                && options.limit.is_none()
                && options.sort.is_none(),
            "clear supports time filters only"
        );
        if !yes {
            ensure!(
                io::stdin().is_terminal() && !options.json,
                "confirmation required, use --yes"
            );
            eprint!("Remove statistics for the selected range? Type yes: ");
            io::stderr().flush()?;
            let mut answer = String::new();
            io::stdin().lock().read_line(&mut answer)?;
            ensure!(answer.trim() == "yes", "statistics were not cleared");
        }
        let cleared = tokio::task::spawn_blocking(move || -> Result<bool> {
            if !paths::prepare(&root, false)? || !root.join(paths::DATABASE).exists() {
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
            if cleared {
                "Statistics cleared"
            } else {
                "No statistics to clear"
            }
        );
        return Ok(());
    }
    let domain = options
        .domain
        .as_deref()
        .map(|host| super::config::normalize_host(host).context("invalid domain filter"))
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
            "--limit and --sort require a row dataset"
        );
    }
    if matches!(dataset, Dataset::Totals) {
        ensure!(
            filter.domain.is_none() && filter.outcome.is_none() && filter.method.is_none(),
            "domain, outcome and method filters apply to task and domain queries"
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
        return tokio::task::spawn_blocking(move || export_rows(&root, dataset, format, &filter))
            .await?;
    }
    let data = tokio::task::spawn_blocking(move || {
        let store = reader(&root)?;
        query(store.as_ref(), dataset, &mut filter)
    })
    .await??;
    match export {
        Some(Format::Csv) => output_csv(dataset, data),
        Some(Format::Json) => output_json(dataset.name(), data),
        None if options.json => output_json(dataset.name(), data),
        None => print_data(dataset, data),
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

pub fn reader(root: &Path) -> Result<Option<Store>> {
    if paths::prepare(root, false)? {
        Store::reader(&root.canonicalize()?.join(paths::DATABASE))
            .context("statistics database cannot be read")
    } else {
        Ok(None)
    }
}

async fn discover_all(root: &Path) -> Result<ipc::Discovery> {
    let root = root.to_path_buf();
    let check = root.clone();
    if !tokio::task::spawn_blocking(move || paths::prepare_dir(&check, false)).await?? {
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

pub async fn status(settings: Settings, json: bool) -> Result<()> {
    let root = paths::root(&settings)?;
    let discovery = discover_all(&root).await?;
    let live = discovery.snapshots;
    let warnings: Vec<_> = discovery
        .issues
        .iter()
        .map(ipc::DiscoveryIssue::label)
        .collect();
    let database = tokio::task::spawn_blocking(move || database_info(&root)).await?;
    let online = live.iter().any(|instance| instance.listen.is_some());
    if json {
        return output_json(
            "status",
            json!({
                "version": env!("CARGO_PKG_VERSION"), "online": online,
                "instances": live, "database": database, "configured_mode": settings.mode, "ipc_warnings": warnings,
            "ipc_state": ipc_state(live.len(), warnings.len())
            }),
        );
    }
    print_live(&live, false, !warnings.is_empty())?;
    println!(
        "Database {} · {} · mode {:?}",
        database.state,
        bytes(database.bytes),
        settings.mode
    );
    for warning in warnings {
        eprintln!("Stats IPC: {warning}");
    }
    Ok(())
}

#[derive(Debug, Serialize)]
pub struct DatabaseInfo {
    pub state: &'static str,
    pub bytes: u64,
}

pub fn database_info(root: &Path) -> DatabaseInfo {
    let state = match paths::prepare(root, false).and_then(|exists| {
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

fn print_live(instances: &[Snapshot], session: bool, unavailable: bool) -> Result<()> {
    let mut out = io::stdout().lock();
    if instances.is_empty() {
        writeln!(
            out,
            "{}",
            if unavailable {
                "BKMSD monitor unavailable"
            } else {
                "No online BKMSD monitor"
            }
        )?;
    }
    for instance in instances {
        writeln!(
            out,
            "{:?} {} · PID {} · {}s · {:?}",
            instance.entry,
            instance
                .listen
                .map(|address| address.to_string())
                .unwrap_or_default(),
            instance.pid,
            instance.uptime_secs,
            instance.mode
        )?;
        if session {
            print_metrics(&mut out, instance.metrics)?;
        } else {
            writeln!(
                out,
                "  ↓ {}/s  ↑ {}/s  peak ↓ {}/s  ↑ {}/s  · {} tasks · {} connections",
                bytes(instance.speed.download_bytes_per_sec),
                bytes(instance.speed.upload_bytes_per_sec),
                bytes(instance.peak_download_bytes_per_sec),
                bytes(instance.peak_upload_bytes_per_sec),
                instance.active_tasks,
                instance.active_connections
            )?;
        }
    }
    Ok(())
}

fn print_data(dataset: Dataset, data: Value) -> Result<()> {
    let mut out = io::stdout().lock();
    match dataset {
        Dataset::Totals => {
            print_metrics(&mut out, serde_json::from_value(data["metrics"].clone())?)?
        }
        Dataset::History | Dataset::Errors => {
            let records: Vec<TaskRecord> = serde_json::from_value(data)?;
            if records.is_empty() {
                writeln!(out, "No matching records")?;
            }
            for task in records {
                writeln!(
                    out,
                    "{}  {:10?}  {:10?}  {:>11}  {:>11}/s  {:.2}s  {}{}{}",
                    display(task.ended_at),
                    task.outcome,
                    task.method,
                    bytes(task.delivered_bytes),
                    bytes(task.average_bytes_per_sec),
                    task.elapsed_millis as f64 / 1000.0,
                    task.domain.as_deref().unwrap_or("—"),
                    task.filename
                        .as_deref()
                        .map(|name| format!(" / {name}"))
                        .unwrap_or_default(),
                    task.error
                        .map(|error| format!("  {error:?}"))
                        .unwrap_or_default()
                )?;
                if let Some(reason) = task.observation.reason {
                    writeln!(out, "  {reason:?}")?;
                }
            }
        }
        Dataset::Domains => {
            let rows = data.as_array().context("invalid domain result")?;
            if rows.is_empty() {
                writeln!(out, "No matching domain records")?;
            }
            for row in rows {
                let totals = &row["totals"];
                writeln!(
                    out,
                    "{:<30} ↓ {:>11} ↑ {:>11}  {} requests  {} downloads  {} retries  {} limited",
                    row["domain"].as_str().unwrap_or_default(),
                    bytes(totals["delivered_bytes"].as_u64().unwrap_or_default()),
                    bytes(totals["upload_bytes"].as_u64().unwrap_or_default()),
                    totals["requests"],
                    totals["tasks"],
                    totals["retries"],
                    totals["rate_limits"]
                )?;
            }
        }
        Dataset::Acceleration => {
            writeln!(out, "Observed outcomes and fallback reasons")?;
            serde_json::to_writer_pretty(&mut out, &data)?;
            writeln!(out)?;
            if data["estimate"].is_null() {
                writeln!(out, "Estimated speedup  N/A (no comparable baseline)")?;
            }
        }
    }
    Ok(())
}

fn print_metrics(out: &mut impl Write, metrics: Metrics) -> Result<()> {
    for (name, value) in serde_json::to_value(metrics)?
        .as_object()
        .context("invalid metric data")?
    {
        let count = value.as_u64().unwrap_or_default();
        let value = if name.ends_with("_bytes") {
            bytes(count)
        } else {
            count.to_string()
        };
        writeln!(out, "{:<27}  {value:>13}", name.replace('_', " "))?;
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

fn export_rows(root: &Path, dataset: Dataset, format: Format, filter: &Filter) -> Result<()> {
    let store = reader(root)?;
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
) -> Result<()> {
    use super::tui::{self, AccelerationView, Data, DomainView, Page};
    let root = paths::root(&settings)?;
    let retention = retention(&settings);
    let mut service = Vec::new();
    tui::run(
        refresh_secs.unwrap_or(settings.sample_secs),
        async |page, refresh_history| {
            let (live, live_warning) = match discover_all(&root).await {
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
                    let stored = reader(&root);
                    let database = match &stored {
                        Ok(Some(_)) => "ready",
                        Ok(None) => "absent",
                        Err(_) => "unavailable",
                    };
                    let mut details = vec![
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
                    if page == Page::Service {
                        details.extend(super::doctor::ca_summary(ca_dir));
                        return Ok((data, details));
                    }
                    let Some(store) = stored? else {
                        return Ok((data, details));
                    };
                    let mut filter = Filter {
                        limit: 300,
                        retention,
                        ..Default::default()
                    };
                    match page {
                        Page::Overview => {
                            data.today = store.totals(Period::Today.range(None, None)?)?;
                            data.total = store.totals(Period::Total.range(None, None)?)?;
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
                    Ok((data, details))
                })
                .await;
                let mut data = match historical {
                    Ok(Ok((data, details))) => {
                        service = details;
                        data
                    }
                    _ => Data {
                        history_warning: true,
                        ..Data::default()
                    },
                };
                data.service.clone_from(&service);
                data.live = live;
                data.live_warning = live_warning;
                Ok(data)
            } else {
                Ok(Data {
                    live,
                    live_warning,
                    service: service.clone(),
                    ..Data::default()
                })
            }
        },
    )
    .await
}
