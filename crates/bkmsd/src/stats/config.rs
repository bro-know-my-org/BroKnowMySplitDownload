use super::model::Mode;
use crate::i18n::I18n;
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
    pub(crate) fn validate(&mut self, config_path: Option<&Path>, i18n: I18n) -> Result<()> {
        for (key, value, min, max) in [
            ("stats.flush_secs", self.flush_secs, 1, 60),
            ("stats.sample_secs", self.sample_secs, 1, 15),
            ("stats.history_days", u64::from(self.history_days), 1, 3650),
            ("stats.error_days", u64::from(self.error_days), 1, 3650),
            ("stats.domain_days", u64::from(self.domain_days), 1, 3650),
            ("stats.max_db_mib", u64::from(self.max_db_mib), 8, 16384),
        ] {
            ensure!(
                (min..=max).contains(&value),
                "{}",
                i18n.format(
                    "cli.config.stats_range",
                    &[("key", &key), ("min", &min), ("max", &max)]
                ),
            );
        }
        ensure!(
            self.exclude_domains.len() <= 128,
            "{}",
            i18n.text("cli.config.stats_domain_limit"),
        );
        for rule in &mut self.exclude_domains {
            *rule = normalize_host(rule).context(i18n.text("cli.config.stats_invalid_domain"))?;
        }
        if let Some(path) = &mut self.directory {
            ensure!(
                !path.as_os_str().is_empty(),
                "{}",
                i18n.text("cli.config.stats_empty_directory")
            );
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
        settings.validate(None, I18n::default()).unwrap();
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
