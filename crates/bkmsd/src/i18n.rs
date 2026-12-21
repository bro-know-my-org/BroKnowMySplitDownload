use std::{collections::HashMap, fmt, str::FromStr, sync::LazyLock};

use serde::{
    Deserialize, Deserializer,
    de::{self, MapAccess, Visitor},
};

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum Language {
    #[default]
    En,
    Zh,
}

impl Language {
    fn from_system_tag(tag: &str) -> Self {
        let primary = tag.trim().split(['-', '_', '.', '@']).next();
        if primary.is_some_and(|tag| tag.eq_ignore_ascii_case("zh")) {
            Self::Zh
        } else {
            Self::En
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum Preference {
    #[default]
    Auto,
    Fixed(Language),
}

impl FromStr for Preference {
    type Err = &'static str;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.to_ascii_lowercase().replace('_', "-").as_str() {
            "auto" => Ok(Self::Auto),
            "en" | "en-us" => Ok(Self::Fixed(Language::En)),
            "zh" | "zh-cn" => Ok(Self::Fixed(Language::Zh)),
            _ => Err("expected auto, en, en-US, zh or zh-CN"),
        }
    }
}

impl<'de> Deserialize<'de> for Preference {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        String::deserialize(deserializer)?
            .parse()
            .map_err(de::Error::custom)
    }
}

pub fn select(
    cli: Option<Preference>,
    env: Option<Preference>,
    config: Option<Preference>,
    system: impl FnOnce() -> Language,
) -> Language {
    match cli.or(env).or(config).unwrap_or_default() {
        Preference::Auto => system(),
        Preference::Fixed(language) => language,
    }
}

#[cfg(target_os = "linux")]
pub fn system_language() -> Language {
    // Message locale follows POSIX precedence, independent of gettext's LANGUAGE.
    ["LC_ALL", "LC_MESSAGES", "LANG"]
        .into_iter()
        .filter_map(std::env::var_os)
        .find(|value| !value.is_empty())
        .and_then(|value| value.into_string().ok())
        .as_deref()
        .map_or(Language::En, Language::from_system_tag)
}

#[cfg(any(target_os = "macos", windows))]
pub fn system_language() -> Language {
    sys_locale::get_locale()
        .as_deref()
        .map_or(Language::En, Language::from_system_tag)
}

#[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
pub fn system_language() -> Language {
    Language::from_system_tag("")
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct I18n(Language);

impl I18n {
    pub const fn new(language: Language) -> Self {
        Self(language)
    }

    pub const fn language(self) -> Language {
        self.0
    }

    pub const fn toggle(self) -> Self {
        match self.0 {
            Language::En => Self(Language::Zh),
            Language::Zh => Self(Language::En),
        }
    }

    pub fn text(self, key: &str) -> &str {
        let catalog = match self.0 {
            Language::En => &*ENGLISH,
            Language::Zh => &*CHINESE,
        };
        let translated = catalog.0.get(key);
        #[cfg(test)]
        assert!(
            translated.is_some() && ENGLISH.0.contains_key(key),
            "missing translation: {key}"
        );
        translated
            .or_else(|| ENGLISH.0.get(key))
            .map(String::as_str)
            .unwrap_or(key)
    }

    pub fn format(self, key: &str, args: &[(&str, &dyn fmt::Display)]) -> String {
        use fmt::Write as _;

        let template = self.text(key);
        let mut output = String::with_capacity(template.len());
        for part in Parts(template) {
            match part {
                Ok(Part::Text(text)) => output.push_str(text),
                Ok(Part::Parameter(name)) => {
                    if let Some((_, value)) = args.iter().find(|(key, _)| *key == name) {
                        let _ = write!(output, "{value}");
                    } else {
                        #[cfg(test)]
                        panic!("missing parameter {name} for {key}");
                        #[cfg(not(test))]
                        let _ = write!(output, "{{{name}}}");
                    }
                }
                Err(_) => return template.to_owned(),
            }
        }
        output
    }
}

static ENGLISH: LazyLock<Catalog> = LazyLock::new(|| {
    serde_json::from_str(include_str!("../locales/en_us.json")).expect("embedded English catalog")
});
static CHINESE: LazyLock<Catalog> = LazyLock::new(|| {
    serde_json::from_str(include_str!("../locales/zh_cn.json")).expect("embedded Chinese catalog")
});

#[derive(Debug)]
struct Catalog(HashMap<String, String>);

impl<'de> Deserialize<'de> for Catalog {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct FlatCatalog;

        impl<'de> Visitor<'de> for FlatCatalog {
            type Value = Catalog;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("an object of translation keys and string values")
            }

            fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Catalog, M::Error> {
                let mut messages = HashMap::new();
                while let Some((key, text)) = map.next_entry::<String, String>()? {
                    if !key.split('.').all(identifier) {
                        return Err(de::Error::custom(format!("invalid translation key {key}")));
                    }
                    if text.trim().is_empty() {
                        return Err(de::Error::custom(format!("empty translation for {key}")));
                    }
                    for part in Parts(&text) {
                        part.map_err(|error| de::Error::custom(format!("{key}: {error}")))?;
                    }
                    if messages.insert(key.clone(), text).is_some() {
                        return Err(de::Error::custom(format!(
                            "duplicate translation key {key}"
                        )));
                    }
                }
                Ok(Catalog(messages))
            }
        }

        deserializer.deserialize_map(FlatCatalog)
    }
}

fn identifier(value: &str) -> bool {
    !value.is_empty()
        && value
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
}

enum Part<'a> {
    Text(&'a str),
    Parameter(&'a str),
}

struct Parts<'a>(&'a str);

impl<'a> Iterator for Parts<'a> {
    type Item = Result<Part<'a>, &'static str>;

    fn next(&mut self) -> Option<Self::Item> {
        let remaining = self.0;
        self.0 = "";
        if remaining.is_empty() {
            return None;
        }
        match remaining.find(['{', '}']) {
            None => Some(Ok(Part::Text(remaining))),
            Some(index) if index > 0 => {
                self.0 = &remaining[index..];
                Some(Ok(Part::Text(&remaining[..index])))
            }
            Some(_) if remaining.starts_with("{{") || remaining.starts_with("}}") => {
                self.0 = &remaining[2..];
                Some(Ok(Part::Text(&remaining[..1])))
            }
            Some(_) => Some(
                match remaining.strip_prefix('{').and_then(|s| s.split_once('}')) {
                    Some((name, tail)) if identifier(name) => {
                        self.0 = tail;
                        Ok(Part::Parameter(name))
                    }
                    _ => Err("unmatched brace or invalid parameter"),
                },
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    #[test]
    fn catalogs_have_matching_keys_and_parameters() {
        fn parameters(text: &str) -> BTreeSet<&str> {
            Parts(text)
                .filter_map(|part| match part.unwrap() {
                    Part::Parameter(name) => Some(name),
                    Part::Text(_) => None,
                })
                .collect()
        }

        assert!(!ENGLISH.0.is_empty());
        assert_eq!(
            ENGLISH.0.keys().collect::<BTreeSet<_>>(),
            CHINESE.0.keys().collect::<BTreeSet<_>>(),
        );
        for (key, text) in &ENGLISH.0 {
            assert_eq!(parameters(text), parameters(&CHINESE.0[key]), "{key}");
        }
    }

    #[test]
    fn malformed_catalogs_fail() {
        for input in [
            r#"{"test.key":"one","test.key":"two"}"#,
            r#"{"test..key":"one"}"#,
            r#"{"test.Key":"one"}"#,
            r#"{"test.key":" "}"#,
            r#"{"test.key":null}"#,
            r#"{"test.key":{"child":"nested"}}"#,
            r#"{"test.key":"{name"}"#,
            r#"{"test.key":"name}"}"#,
            r#"{"test.key":"{invalid name}"}"#,
        ] {
            assert!(serde_json::from_str::<Catalog>(input).is_err(), "{input}");
        }
        assert!(serde_json::from_str::<Catalog>(r#"{"test.key":"{{{name}}}"}"#).is_ok());
    }

    #[test]
    fn interpolation_preserves_literal_braces_and_parameter_values() {
        let value = "file-{path}.toml";
        let args = &[("path", &value as &dyn fmt::Display)];
        assert_eq!(
            I18n::new(Language::En).format("cli.config.read", args),
            "cannot read file-{path}.toml",
        );
        assert_eq!(
            I18n::new(Language::Zh).format("cli.config.read", args),
            "无法读取 file-{path}.toml",
        );
        let parts: Vec<_> = Parts("{{{path}}}").map(Result::unwrap).collect();
        assert!(matches!(
            parts.as_slice(),
            [Part::Text("{"), Part::Parameter("path"), Part::Text("}")]
        ));
    }

    #[test]
    fn language_sources_and_system_tags() {
        let en = "EN_us".parse().ok();
        let zh = "ZH-cn".parse().ok();
        let auto = "AuTo".parse().ok();
        assert_eq!(select(zh, en, zh, || Language::En), Language::Zh);
        assert_eq!(select(None, en, zh, || Language::Zh), Language::En);
        assert_eq!(select(None, None, zh, || Language::En), Language::Zh);
        assert_eq!(select(auto, zh, zh, || Language::En), Language::En);
        assert_eq!(select(None, None, None, || Language::Zh), Language::Zh);
        for tag in ["zh_CN.UTF-8@pinyin", "zh-Hant-TW", "ZH_HK", "zh"] {
            assert_eq!(Language::from_system_tag(tag), Language::Zh);
        }
        for tag in ["C.UTF-8", "POSIX", "de_DE", "english", "", "zho"] {
            assert_eq!(Language::from_system_tag(tag), Language::En);
        }
        for value in ["", "zh-TW", "zh_CN.UTF-8", " en", "de"] {
            assert!(value.parse::<Preference>().is_err(), "{value}");
        }
    }
}
