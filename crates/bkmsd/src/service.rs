use crate::{ProxySettings, i18n::I18n, persistent::Persistent, share::Pool};
use anyhow::{Context, Result, ensure};
use bkmsd_core::{Config, Engine};
use std::{path::PathBuf, sync::Arc};

#[derive(clap::Args)]
pub struct Storage {
    /// Persist verified anonymous ranges in a dedicated, exclusive directory.
    #[arg(long, conflicts_with = "coalesce_dir")]
    cache_dir: Option<PathBuf>,
    /// Maximum stored payload in MiB (default 1024).
    #[arg(long)]
    cache_mib: Option<u32>,
    /// Share active anonymous downloads via a private temporary directory.
    #[arg(long)]
    coalesce_dir: Option<PathBuf>,
    /// Aggregate temporary payload budget in MiB (default 1024).
    #[arg(long)]
    coalesce_mib: Option<u32>,
}

pub enum Mode {
    Direct,
    Persistent(PathBuf, u32),
    Coalesce(PathBuf, u32),
}

impl Storage {
    pub fn resolve(self, proxy: &ProxySettings, config: &Config, i18n: I18n) -> Result<Mode> {
        ensure!(
            proxy.cache_dir.is_none() || proxy.coalesce_dir.is_none(),
            i18n.text("cli.serve.error.conflicting_directories")
        );
        ensure!(
            proxy.cache_mib.is_none() || proxy.cache_dir.is_some(),
            i18n.text("cli.serve.error.config_cache_budget")
        );
        ensure!(
            proxy.coalesce_mib.is_none() || proxy.coalesce_dir.is_some(),
            i18n.text("cli.serve.error.config_spool_budget")
        );
        let (cache, spool) = match (self.cache_dir, self.coalesce_dir) {
            (None, None) => (proxy.cache_dir.clone(), proxy.coalesce_dir.clone()),
            explicit => explicit,
        };
        ensure!(
            self.cache_mib.is_none() || cache.is_some(),
            i18n.text("cli.serve.error.cache_budget_requires_dir")
        );
        ensure!(
            self.coalesce_mib.is_none() || spool.is_some(),
            i18n.text("cli.serve.error.spool_budget_requires_dir")
        );
        if let Some(dir) = cache {
            let mib = self.cache_mib.or(proxy.cache_mib).unwrap_or(1024);
            ensure!(
                !dir.as_os_str().is_empty(),
                i18n.text("cli.serve.error.empty_cache_dir")
            );
            ensure!(
                config.accelerate,
                i18n.text("cli.serve.error.cache_requires_acceleration")
            );
            ensure!(
                (u64::from(mib) << 20) >= config.segment_size as u64,
                i18n.text("cli.serve.error.cache_budget_too_small")
            );
            return Ok(Mode::Persistent(dir, mib));
        }
        if let Some(dir) = spool {
            let mib = self.coalesce_mib.or(proxy.coalesce_mib).unwrap_or(1024);
            ensure!(
                !dir.as_os_str().is_empty(),
                i18n.text("cli.serve.error.empty_spool_dir")
            );
            ensure!(
                (1..=tokio::sync::Semaphore::MAX_PERMITS).contains(&(mib as usize)),
                i18n.text("cli.serve.error.invalid_spool_budget")
            );
            return Ok(Mode::Coalesce(dir, mib));
        }
        Ok(Mode::Direct)
    }
}

impl Mode {
    pub fn mode(&self) -> &'static str {
        match self {
            Self::Direct => "direct",
            Self::Persistent(..) => "persistent",
            Self::Coalesce(..) => "coalesce",
        }
    }

    pub fn budget(&self) -> Option<u32> {
        match self {
            Self::Direct => None,
            Self::Persistent(_, n) | Self::Coalesce(_, n) => Some(*n),
        }
    }

    pub fn open(
        self,
        engine: Engine,
        reporter: &crate::telemetry::Reporter,
        i18n: I18n,
    ) -> Result<(Engine, Option<Pool>)> {
        match self {
            Self::Direct => Ok((engine, None)),
            Self::Coalesce(dir, mib) => {
                let mut pool =
                    Pool::new(dir, mib).context(i18n.text("cli.serve.error.open_spool"))?;
                pool.reporter = reporter.clone();
                Ok((engine, Some(pool)))
            }
            Self::Persistent(dir, mib) => {
                let mut cache = Persistent::open(dir, mib, engine.config().segment_size)
                    .context(i18n.text("cli.serve.error.open_cache"))?;
                cache.reporter = reporter.clone();
                Ok((engine.with_cache(Arc::new(cache)), None))
            }
        }
    }
}
