use super::model::Mode;
use anyhow::{Context, Result, ensure};
use serde::Deserialize;
use std::path::{Path, PathBuf};

#[derive(Clone, Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Settings {
    pub mode: Mode,
    pub directory: Option<PathBuf>,
    pub flush_secs: u64,
    pub sample_secs: u64,
    pub history_days: u32,
    pub error_days: u32,
    pub domain_days: u32,
    pub max_db_mib: u32,
    pub record_filenames: bool,
    pub exclude_domains: Vec<String>,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            mode: Mode::Basic,
            directory: None,
            flush_secs: 5,
            sample_secs: 1,
            history_days: 30,
            error_days: 7,
            domain_days: 90,
            max_db_mib: 256,
            record_filenames: false,
            exclude_domains: Vec::new(),
        }
    }
}

impl Settings {
    pub fn validate(&mut self, config_path: Option<&Path>) -> Result<()> {
        ensure!(
            (1..=60).contains(&self.flush_secs),
            "stats.flush_secs must be 1–60"
        );
        ensure!(
            (1..=15).contains(&self.sample_secs),
            "stats.sample_secs must be 1–15"
        );
        ensure!(
            (1..=3650).contains(&self.history_days),
            "stats.history_days must be 1–3650"
        );
        ensure!(
            (1..=3650).contains(&self.error_days),
            "stats.error_days must be 1–3650"
        );
        ensure!(
            (1..=3650).contains(&self.domain_days),
            "stats.domain_days must be 1–3650"
        );
        ensure!(
            (8..=16384).contains(&self.max_db_mib),
            "stats.max_db_mib must be 8–16384"
        );
        ensure!(
            self.exclude_domains.len() <= 128,
            "stats.exclude_domains accepts up to 128 domains"
        );
        for rule in &mut self.exclude_domains {
            *rule = normalize_host(rule).context("invalid stats.exclude_domains entry")?;
        }
        if let Some(path) = &mut self.directory {
            ensure!(!path.as_os_str().is_empty(), "empty stats.directory");
            if let Some(base) = config_path.and_then(Path::parent) {
                *path = base.join(&*path);
            }
        }
        Ok(())
    }

    pub fn identity(
        &self,
        host: Option<&str>,
        filename: Option<&str>,
    ) -> (Option<String>, Option<String>) {
        if self.mode != Mode::Detailed {
            return (None, None);
        }
        let domain = host.and_then(normalize_host);
        if domain.as_ref().is_some_and(|host| {
            self.exclude_domains.iter().any(|rule| {
                host == rule
                    || host
                        .strip_suffix(rule)
                        .is_some_and(|prefix| prefix.ends_with('.'))
            })
        }) {
            return (None, None);
        }
        let filename = filename
            .filter(|name| {
                self.record_filenames
                    && domain.is_some()
                    && !name.is_empty()
                    && name.len() <= 192
                    && !matches!(*name, "." | "..")
                    && !name.contains(['/', '\\', '?', '#', '%', ':', '@', '='])
                    && !name.chars().any(char::is_control)
            })
            .map(str::to_owned);
        (domain, filename)
    }
}

pub fn normalize_host(host: &str) -> Option<String> {
    let host = host.strip_suffix('.').unwrap_or(host);
    let address = host
        .strip_prefix('[')
        .and_then(|host| host.strip_suffix(']'))
        .unwrap_or(host);
    if let Ok(address) = address.parse::<std::net::IpAddr>() {
        return Some(address.to_string());
    }
    (!host.is_empty()
        && host.len() <= 253
        && host.split('.').all(|label| {
            !label.is_empty()
                && label.len() <= 63
                && label
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
        }))
    .then(|| host.to_ascii_lowercase())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identity_obeys_mode_and_suffix_boundary() {
        let mut settings = Settings {
            exclude_domains: vec!["EXAMPLE.org.".into()],
            record_filenames: true,
            ..Settings::default()
        };
        settings.validate(None).unwrap();
        assert_eq!(
            settings.identity(Some("public.org"), Some("file.zip")),
            (None, None)
        );
        settings.mode = Mode::Detailed;
        assert_eq!(
            settings.identity(Some("cdn.Example.org."), Some("file.zip")),
            (None, None)
        );
        assert_eq!(
            settings.identity(Some("notexample.org"), Some("a%2fb")),
            (Some("notexample.org".into()), None)
        );
        assert_eq!(
            settings
                .identity(Some("public.org"), Some("安装包.zip"))
                .1
                .as_deref(),
            Some("安装包.zip")
        );
    }
}
