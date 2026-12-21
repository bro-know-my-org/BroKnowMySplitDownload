mod cache;
mod cli_help;
mod download;
mod extents;
mod forward;
mod i18n;
mod lifecycle;
mod persistent;
mod proxy;
mod prune;
mod resume;
mod service;
mod share;
mod share_policy;
pub mod stats;
mod telemetry;
mod tls;

use std::{
    ffi::OsString,
    io,
    net::SocketAddr,
    path::{Path, PathBuf},
    str::FromStr,
};

use anyhow::{Context, Result, bail};
use bkmsd_core::{Config, Engine};
use clap::{FromArgMatches, Parser, Subcommand};
use i18n::{I18n, Preference};
use serde::Deserialize;

#[derive(Parser)]
#[command(version, about = "Download or proxy HTTP files")]
struct Cli {
    /// Read settings from a TOML file. Command-line values take precedence.
    #[arg(long, global = true)]
    config: Option<PathBuf>,
    #[arg(long, global = true, value_name = "LANGUAGE")]
    lang: Option<Preference>,
    /// Disable parallel acceleration.
    #[arg(long, global = true)]
    no_accelerate: bool,
    /// Tune parallelism up to the configured concurrency (experimental).
    #[arg(long, global = true, conflicts_with = "no_adaptive")]
    adaptive: bool,
    #[arg(long, global = true)]
    no_adaptive: bool,
    /// Report JSON progress to stderr every N seconds (download/bench, 0 disables).
    #[arg(long, global = true, default_value_t = 0)]
    progress_secs: u64,
    /// Stop each download or bench run after N seconds (0 disables).
    #[arg(long, global = true, default_value_t = 0)]
    timeout_secs: u64,
    /// Enable progressive parallel downloads.
    #[arg(long, global = true, conflicts_with = "no_progressive")]
    progressive: bool,
    /// Disable progressive parallel downloads.
    #[arg(long, global = true)]
    no_progressive: bool,
    /// Segment size in bytes or with a unit, e.g. 2MiB.
    #[arg(long, global = true)]
    segment_size: Option<Size>,
    /// Minimum object size for acceleration.
    #[arg(long, global = true)]
    threshold: Option<Size>,
    /// Maximum size of the download window.
    #[arg(long, global = true)]
    window_size: Option<Size>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Query local traffic and download statistics.
    Stats(stats::cli::Options),
    /// Show local proxies and statistics storage.
    Status {
        #[arg(long)]
        json: bool,
    },
    /// Diagnose the local proxy and optionally test a small upstream request.
    Doctor(stats::doctor::Options),
    /// Open the terminal traffic dashboard.
    Tui {
        /// Refresh live data every N seconds.
        #[arg(long, value_parser = clap::value_parser!(u64).range(1..=60))]
        refresh_secs: Option<u64>,
    },

    /// Install or remove trust for the default local HTTPS proxy CA.
    Ca {
        #[arg(value_enum)]
        action: forward::trust::Action,
    },
    /// Evict oldest inactive entries in a dedicated BKMSD cache directory.
    CachePrune {
        #[arg(long)]
        cache_dir: PathBuf,
        #[arg(long)]
        max_mib: u64,
    },
    /// Save a file without overwriting an existing destination.
    Download {
        url: String,
        #[arg(short, long)]
        output: Option<PathBuf>,
        #[arg(long)]
        sha256: Option<String>,
        /// Reuse verified files by SHA-256, including across processes.
        #[arg(long, requires = "sha256")]
        cache_dir: Option<PathBuf>,
        /// Persist verified prefixes for accelerated downloads and resume after interruption.
        #[arg(long, requires = "cache_dir")]
        resume: bool,
        #[arg(short, long)]
        concurrency: Option<usize>,
    },
    /// Download the entire file once per concurrency value and compare hashes.
    Bench {
        url: String,
        #[arg(
            short,
            long,
            required = true,
            value_delimiter = ',',
            value_name = "N,N,..."
        )]
        concurrency: Vec<usize>,
    },
    /// Loopback HTTP proxy. CONNECT tunnels are opaque unless explicitly configured.
    Forward {
        /// Validate the listener and optional TLS identity without binding.
        #[arg(long)]
        check: bool,
        #[arg(short, long)]
        concurrency: Option<usize>,
        #[command(flatten)]
        options: forward::Options,
    },
    /// Run a reverse proxy for a fixed upstream origin.
    Serve {
        /// Emit aggregate proxy counters as JSON to stderr every N seconds (0 disables).
        #[arg(long)]
        stats_secs: Option<u32>,
        /// Validate and print effective service settings without starting the proxy.
        #[arg(long)]
        check: bool,
        #[command(flatten)]
        storage: service::Storage,
        /// Defaults to 127.0.0.1:8080.
        #[arg(long)]
        listen: Option<SocketAddr>,
        #[arg(long)]
        upstream: Option<http::Uri>,
        #[arg(short, long)]
        concurrency: Option<usize>,
    },
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Settings {
    download: DownloadSettings,
    proxy: ProxySettings,
    forward: forward::Options,
    stats: stats::config::Settings,
    ui: UiSettings,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct UiSettings {
    language: Preference,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct DownloadSettings {
    accelerate: Option<bool>,
    progressive: Option<bool>,
    adaptive: Option<bool>,
    concurrency: Option<usize>,
    segment_size: Option<Size>,
    threshold: Option<Size>,
    window_size: Option<Size>,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct ProxySettings {
    stats_secs: Option<u32>,
    listen: Option<SocketAddr>,
    upstream: Option<String>,
    cache_dir: Option<PathBuf>,
    cache_mib: Option<u32>,
    coalesce_dir: Option<PathBuf>,
    coalesce_mib: Option<u32>,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(try_from = "SizeInput")]
struct Size(u64);

#[derive(Deserialize)]
#[serde(untagged)]
enum SizeInput {
    Bytes(u64),
    Text(String),
}

impl TryFrom<SizeInput> for Size {
    type Error = anyhow::Error;

    fn try_from(input: SizeInput) -> Result<Self> {
        match input {
            SizeInput::Bytes(n) => Ok(Self(n)),
            SizeInput::Text(s) => s.parse(),
        }
    }
}

impl FromStr for Size {
    type Err = anyhow::Error;

    fn from_str(input: &str) -> Result<Self> {
        let s = input.trim();
        let digits = s.bytes().take_while(u8::is_ascii_digit).count();
        let (number, unit) = s.split_at(digits);
        let n: u64 = number.parse().context("expected integer byte count")?;
        let multiplier = match unit.trim().to_ascii_lowercase().as_str() {
            "" | "b" => 1,
            "kib" => 1 << 10,
            "mib" => 1 << 20,
            "gib" => 1 << 30,
            "kb" => 1_000,
            "mb" => 1_000_000,
            "gb" => 1_000_000_000,
            _ => bail!("expected B, KiB, MiB, GiB, KB, MB or GB"),
        };
        Ok(Self(n.checked_mul(multiplier).context("size overflow")?))
    }
}

impl Cli {
    fn engine_config(&self, settings: DownloadSettings, i18n: I18n) -> Result<Config> {
        // Clap can validate each side of the subcommand before propagating global flags.
        if self.progressive && self.no_progressive {
            bail!("{}", i18n.text("cli.config.progressive_conflict"));
        }
        if self.adaptive && self.no_adaptive {
            bail!("{}", i18n.text("cli.config.adaptive_conflict"));
        }
        let mut config = Config {
            adaptive: self.adaptive || (!self.no_adaptive && settings.adaptive.unwrap_or(false)),
            ..Default::default()
        };
        let concurrency = match &self.command {
            Command::Download { concurrency, .. }
            | Command::Forward { concurrency, .. }
            | Command::Serve { concurrency, .. } => *concurrency,
            _ => None,
        };
        config.concurrency = concurrency
            .or(settings.concurrency)
            .unwrap_or(config.concurrency);
        config.accelerate = !self.no_accelerate && settings.accelerate.unwrap_or(config.accelerate);
        config.progressive = self.progressive
            || (!self.no_progressive && settings.progressive.unwrap_or(config.progressive));
        if let Some(Size(n)) = self.threshold.or(settings.threshold) {
            config.threshold = n;
        }
        if let Some(Size(n)) = self.segment_size.or(settings.segment_size) {
            config.segment_size = n
                .try_into()
                .context(i18n.text("cli.config.segment_too_large"))?;
        }
        if let Some(Size(n)) = self.window_size.or(settings.window_size) {
            config.window_size = n
                .try_into()
                .context(i18n.text("cli.config.window_too_large"))?;
        }
        Ok(config)
    }
}

enum ConfigError {
    Read(io::Error),
    Parse(toml::de::Error),
}

impl ConfigError {
    fn display(self, path: &Path, diagnostic: bool, i18n: I18n) -> anyhow::Error {
        match self {
            Self::Read(error) if diagnostic => anyhow::Error::msg(
                i18n.format("cli.config.diagnostic_read", &[("kind", &error.kind())]),
            ),
            Self::Parse(_) if diagnostic => {
                anyhow::Error::msg(i18n.text("cli.config.diagnostic_parse"))
            }
            Self::Read(error) => anyhow::Error::new(error)
                .context(i18n.format("cli.config.read", &[("path", &path.display())])),
            Self::Parse(error) => anyhow::Error::new(error)
                .context(i18n.format("cli.config.parse", &[("path", &path.display())])),
        }
    }
}

fn read_settings(path: &Path) -> Result<Settings, ConfigError> {
    let input = std::fs::read_to_string(path).map_err(ConfigError::Read)?;
    toml::from_str(&input).map_err(ConfigError::Parse)
}

fn parse_startup(mut args: Vec<OsString>) -> Result<(Cli, Settings, I18n)> {
    use clap::error::ErrorKind;

    cli_help::move_help_preferences(&mut args);
    let (preferred_language, preferred_config) = cli_help::preferences(&args);
    let env = std::env::var("BKMSD_LANG")
        .ok()
        .and_then(|value| value.parse().ok());
    let mut system_language = None;
    let mut system = || *system_language.get_or_insert_with(i18n::system_language);
    let early = I18n::new(i18n::select(preferred_language, env, None, &mut system));
    let mut matches = match cli_help::command(early).try_get_matches_from(&args) {
        Ok(matches) => matches,
        Err(error) => {
            if matches!(
                error.kind(),
                ErrorKind::DisplayHelp | ErrorKind::DisplayHelpOnMissingArgumentOrSubcommand
            ) && preferred_language.or(env).is_none()
                && let Some(path) = preferred_config
                && path.is_file()
                && let Ok(settings) = read_settings(&path)
            {
                let language = i18n::select(None, None, Some(settings.ui.language), &mut system);
                if language != early.language()
                    && let Err(help) =
                        cli_help::command(I18n::new(language)).try_get_matches_from(args)
                {
                    help.exit();
                }
            }
            error.exit();
        }
    };
    let cli = Cli::from_arg_matches_mut(&mut matches).unwrap_or_else(|error| error.exit());
    let mut settings = match &cli.config {
        Some(path) => read_settings(path).map_err(|error| {
            error.display(path, matches!(cli.command, Command::Doctor(_)), early)
        })?,
        None => Settings::default(),
    };
    let i18n = I18n::new(i18n::select(
        cli.lang,
        env,
        Some(settings.ui.language),
        system,
    ));
    if let Some(path) = cli
        .config
        .as_deref()
        .filter(|_| matches!(cli.command, Command::Serve { .. }))
    {
        let base = path
            .parent()
            .context(i18n.text("cli.config.invalid_path"))?;
        for dir in [
            &mut settings.proxy.cache_dir,
            &mut settings.proxy.coalesce_dir,
        ]
        .into_iter()
        .flatten()
        {
            if dir.as_os_str().is_empty() {
                bail!("{}", i18n.text("cli.config.empty_proxy_directory"));
            }
            *dir = base.join(&*dir);
        }
    }
    Ok((cli, settings, i18n))
}

#[tokio::main]
async fn main() -> Result<()> {
    let (mut cli, mut settings, i18n) = parse_startup(std::env::args_os().collect())?;
    settings.stats.validate(cli.config.as_deref(), i18n)?;
    if let Command::Forward { options, .. } = &mut cli.command {
        options.merge(std::mem::take(&mut settings.forward), cli.config.as_deref());
    }
    let config = cli.engine_config(settings.download, i18n)?;
    let reporting = download::Reporting {
        progress_secs: cli.progress_secs,
        timeout_secs: cli.timeout_secs,
    };
    if !matches!(
        cli.command,
        Command::Download { .. } | Command::Bench { .. }
    ) && (cli.progress_secs != 0 || cli.timeout_secs != 0)
    {
        bail!("{}", i18n.text("cli.config.reporting_scope"));
    }
    match cli.command {
        Command::Stats(options) => return stats::cli::run(options, settings.stats, i18n).await,
        Command::Status { json } => return stats::cli::status(settings.stats, json, i18n).await,
        Command::Doctor(options) => {
            let mut forward = forward::Options::default();
            forward.merge(settings.forward, cli.config.as_deref());
            return stats::doctor::run(
                options,
                settings.stats,
                forward.listen,
                forward.ca_dir,
                i18n,
            )
            .await;
        }
        Command::Tui { refresh_secs } => {
            let mut forward = forward::Options::default();
            forward.merge(settings.forward, cli.config.as_deref());
            return stats::cli::tui(settings.stats, refresh_secs, forward.ca_dir, i18n).await;
        }
        _ => {}
    }
    #[cfg(unix)]
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let shutdown_mode = match cli.command {
        Command::Serve { check: false, .. } | Command::Forward { check: false, .. } => {
            ShutdownMode::Drain
        }
        Command::CachePrune { .. } => ShutdownMode::FinishPrune,
        _ => ShutdownMode::Immediate,
    };
    let termination = async {
        #[cfg(unix)]
        terminate.recv().await;
        #[cfg(not(unix))]
        std::future::pending::<()>().await;
    };
    let (shutdown, stop) = tokio::sync::watch::channel(());
    let seconds = match &cli.command {
        Command::Serve { stats_secs, .. } => stats_secs.or(settings.proxy.stats_secs),
        Command::Forward { options, .. } => options.stats_secs,
        _ => None,
    }
    .unwrap_or_default();
    if seconds != 0 && settings.stats.mode == stats::model::Mode::Off {
        bail!("{}", i18n.text("cli.config.stats_mode"));
    }
    let entry = match &cli.command {
        Command::Forward { check: false, .. } => Some(stats::model::Entry::Forward),
        Command::Serve { check: false, .. } => Some(stats::model::Entry::Serve),
        Command::Download { .. } => Some(stats::model::Entry::Download),
        _ => None,
    };
    let reporter = telemetry::Reporter::new(seconds > 0, settings.stats, entry, i18n);
    let runtime = stats::runtime::Runtime::start(reporter.2.clone());
    let task = execute(
        cli.command,
        config,
        settings.proxy,
        reporting,
        stop,
        &reporter,
        i18n,
    );
    let result = run_command(
        task,
        termination,
        shutdown,
        &reporter,
        seconds,
        shutdown_mode,
        i18n,
    )
    .await;
    runtime.finish().await;
    result
}

#[derive(Clone, Copy, PartialEq)]
enum ShutdownMode {
    Immediate,
    FinishPrune,
    Drain,
}

async fn run_command(
    task: impl Future<Output = Result<()>>,
    termination: impl Future<Output = ()>,
    shutdown: tokio::sync::watch::Sender<()>,
    reporter: &telemetry::Reporter,
    seconds: u32,
    mode: ShutdownMode,
    i18n: I18n,
) -> Result<()> {
    tokio::pin!(task);
    let reason = tokio::select! {
        _ = reporter.periodic(seconds) => unreachable!(),
        _ = termination => "cli.shutdown.terminated",
        result = &mut task => return result,
        signal = tokio::signal::ctrl_c() => {
            signal?;
            "cli.shutdown.interrupted"
        }
    };
    if mode != ShutdownMode::Drain {
        if mode == ShutdownMode::FinishPrune {
            shutdown.send_replace(());
            task.await?;
        }
        bail!("{}", i18n.text(reason));
    }
    shutdown.send_replace(());
    let drain = async {
        task.await?;
        // CONNECT upgrades outlive their HTTP connection task.
        shutdown.closed().await;
        Ok::<_, anyhow::Error>(())
    };
    let phase = tokio::select! {
        result = drain => { result?; "stopped" },
        _ = tokio::time::sleep(std::time::Duration::from_secs(10)) => {
            // Do not block the shutdown deadline on a stalled stderr pipe.
            "timeout"
        }
        signal = tokio::signal::ctrl_c() => { signal?; "interrupted" }
    };
    let _ = tokio::time::timeout(std::time::Duration::from_secs(1), reporter.emit(phase)).await;
    Ok(())
}

async fn execute(
    command: Command,
    config: Config,
    proxy: ProxySettings,
    reporting: download::Reporting,
    stop: lifecycle::Shutdown,
    reporter: &telemetry::Reporter,
    i18n: I18n,
) -> Result<()> {
    match command {
        Command::Stats(_) | Command::Status { .. } | Command::Tui { .. } | Command::Doctor(_) => {
            unreachable!()
        }
        Command::Ca { action } => forward::trust::manage(action, i18n).await,
        Command::CachePrune { cache_dir, max_mib } => {
            prune::prune(cache_dir, max_mib, stop, i18n).await
        }
        Command::Download {
            url,
            output,
            sha256,
            cache_dir,
            resume,
            ..
        } => {
            download::download(
                reporter.attach(Engine::new(config)?),
                download::Options {
                    url,
                    output,
                    sha256,
                    cache_dir,
                    resume,
                },
                reporting,
                reporter,
                i18n,
            )
            .await
        }
        Command::Bench { url, concurrency } => {
            eprintln!(
                "{}",
                i18n.format(
                    "cli.bench.traffic_warning",
                    &[("count", &concurrency.len())]
                )
            );
            download::bench(config, url, concurrency, reporting, i18n).await
        }
        Command::Forward { options, check, .. } => {
            forward::serve(reporter, config, options, check, stop, i18n).await
        }
        Command::Serve {
            listen,
            upstream,
            check,
            storage,
            ..
        } => {
            let storage = storage.resolve(&proxy, &config, i18n)?;
            let listen = listen
                .or(proxy.listen)
                .unwrap_or(([127, 0, 0, 1], 8080).into());
            let upstream = match upstream {
                Some(uri) => uri,
                None => proxy
                    .upstream
                    .context(i18n.text("cli.serve.upstream_required"))?
                    .parse()
                    .context(i18n.text("cli.serve.upstream_invalid"))?,
            };
            proxy::validate(listen, &upstream, i18n)?;
            let engine = Engine::new(config)?;
            if check {
                println!(
                    "{}",
                    serde_json::json!({
                        "listen": listen, "upstream": upstream.to_string(),
                        "mode": storage.mode(), "budget_mib": storage.budget(),
                    })
                );
                return Ok(());
            }
            let engine = reporter.attach(engine);
            let (engine, pool) = if matches!(storage, service::Mode::Direct) {
                (engine, None)
            } else {
                let stats = reporter.clone();
                tokio::task::spawn_blocking(move || storage.open(engine, &stats, i18n)).await??
            };
            proxy::serve(reporter, engine, listen, upstream, pool, stop, i18n).await
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_overrides_example_settings() {
        let settings: Settings =
            toml::from_str(include_str!("../../../bkmsd.example.toml")).unwrap();
        let cli = Cli::try_parse_from([
            "bkmsd",
            "--no-accelerate",
            "serve",
            "-c",
            "2",
            "--threshold",
            "3MB",
        ])
        .unwrap();
        let config = cli
            .engine_config(settings.download, I18n::default())
            .unwrap();
        assert!(!config.accelerate);
        assert_eq!(config.concurrency, 2);
        assert_eq!(config.threshold, 3_000_000);
        assert_eq!(config.segment_size, 2 << 20);
        assert_eq!(config.window_size, 16 << 20);
        assert!(settings.proxy.listen.unwrap().ip().is_loopback());
    }

    #[test]
    fn progressive_uses_engine_default_then_settings_then_flags() {
        let cli = Cli::try_parse_from(["bkmsd", "serve"]).unwrap();
        assert_eq!(
            cli.engine_config(DownloadSettings::default(), I18n::default())
                .unwrap()
                .progressive,
            Config::default().progressive
        );
        for (enabled, flag) in [(false, "--progressive"), (true, "--no-progressive")] {
            let settings = || {
                toml::from_str::<Settings>(&format!("[download]\nprogressive = {enabled}"))
                    .unwrap()
                    .download
            };
            assert_eq!(
                cli.engine_config(settings(), I18n::default())
                    .unwrap()
                    .progressive,
                enabled
            );
            let override_cli = Cli::try_parse_from(["bkmsd", "serve", flag]).unwrap();
            assert_eq!(
                override_cli
                    .engine_config(settings(), I18n::default())
                    .unwrap()
                    .progressive,
                !enabled
            );
        }
        assert!(
            Cli::try_parse_from(["bkmsd", "serve", "--progressive", "--no-progressive"]).is_err()
        );
        if let Ok(cli) =
            Cli::try_parse_from(["bkmsd", "--progressive", "serve", "--no-progressive"])
        {
            assert!(
                cli.engine_config(DownloadSettings::default(), I18n::default())
                    .is_err()
            );
        }
    }

    #[test]
    fn bench_requires_explicit_runs() {
        let args = ["bkmsd", "bench", "https://example.org"];
        assert!(Cli::try_parse_from(args).is_err());
        let cli = Cli::try_parse_from(args.into_iter().chain(["--concurrency", "1,2,4"])).unwrap();
        assert!(
            matches!(cli.command, Command::Bench { concurrency, .. } if concurrency == [1,2,4])
        );
    }

    #[test]
    fn sizes_and_unknown_keys_are_checked() {
        let settings: Settings = toml::from_str("[download]\nthreshold = 123").unwrap();
        assert_eq!(settings.download.threshold.unwrap().0, 123);
        for bad in ["-1", "1.5MiB", "2Mx", "18446744073709551615GiB"] {
            assert!(bad.parse::<Size>().is_err());
        }
        assert!(toml::from_str::<Settings>("[download]\nthreshol = 1").is_err());
    }
}
