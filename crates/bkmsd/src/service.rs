use crate::{ProxySettings, persistent::Persistent, share::Pool};
use anyhow::{Result, ensure};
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
    pub fn resolve(self, proxy: &ProxySettings, config: &Config) -> Result<Mode> {
        ensure!(
            proxy.cache_dir.is_none() || proxy.coalesce_dir.is_none(),
            "conflicting proxy directories"
        );
        ensure!(
            proxy.cache_mib.is_none() || proxy.cache_dir.is_some(),
            "proxy.cache_mib requires proxy.cache_dir"
        );
        ensure!(
            proxy.coalesce_mib.is_none() || proxy.coalesce_dir.is_some(),
            "proxy.coalesce_mib requires proxy.coalesce_dir"
        );
        let (cache, spool) = match (self.cache_dir, self.coalesce_dir) {
            (None, None) => (proxy.cache_dir.clone(), proxy.coalesce_dir.clone()),
            explicit => explicit,
        };
        ensure!(
            self.cache_mib.is_none() || cache.is_some(),
            "--cache-mib requires a cache directory"
        );
        ensure!(
            self.coalesce_mib.is_none() || spool.is_some(),
            "--coalesce-mib requires a sharing directory"
        );
        if let Some(dir) = cache {
            let mib = self.cache_mib.or(proxy.cache_mib).unwrap_or(1024);
            ensure!(!dir.as_os_str().is_empty(), "empty cache directory");
            ensure!(
                config.accelerate,
                "persistent proxy cache requires acceleration"
            );
            ensure!(
                (u64::from(mib) << 20) >= config.segment_size as u64,
                "cache must fit at least one segment"
            );
            return Ok(Mode::Persistent(dir, mib));
        }
        if let Some(dir) = spool {
            let mib = self.coalesce_mib.or(proxy.coalesce_mib).unwrap_or(1024);
            ensure!(!dir.as_os_str().is_empty(), "empty sharing directory");
            ensure!(
                (1..=tokio::sync::Semaphore::MAX_PERMITS).contains(&(mib as usize)),
                "invalid shared spool budget"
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
    ) -> Result<(Engine, Option<Pool>)> {
        match self {
            Self::Direct => Ok((engine, None)),
            Self::Coalesce(dir, mib) => {
                let mut pool = Pool::new(dir, mib)?;
                pool.reporter = reporter.clone();
                Ok((engine, Some(pool)))
            }
            Self::Persistent(dir, mib) => {
                let mut cache = Persistent::open(dir, mib, engine.config().segment_size)?;
                cache.reporter = reporter.clone();
                Ok((engine.with_cache(Arc::new(cache)), None))
            }
        }
    }
}
