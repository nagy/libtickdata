//! Config file and environment resolution.
//!
//! A config file holds one table per source:
//!
//! ```toml
//! [sources.demo]
//! kind = "demo"
//! symbol = "ES"
//! count = 3
//! ```
//!
//! `kind` selects the Rust implementation; every other key is passed to that
//! implementation untouched. Environment variables override the file and can
//! define sources that the file does not mention:
//!
//! | Variable | Effect |
//! |---|---|
//! | `TICKDATA_CONFIG` | config file path |
//! | `TICKDATA_SOURCES` | comma-separated names to keep, in any order; empty keeps all |
//! | `TICKDATA_DEFAULT_SOURCE` | source used when the caller names none |
//! | `TICKDATA_SOURCE_<NAME>__KIND` | set or create a source kind |
//! | `TICKDATA_SOURCE_<NAME>__<OPTION>` | set one option, as a string |
//!
//! `<NAME>` is the configured name upper-cased with every non-alphanumeric
//! character replaced by `_`; `<OPTION>` is the option key upper-cased. A
//! source created from the environment alone is named after the lower-cased
//! `<NAME>`, so `TICKDATA_SOURCE_MY_FEED__KIND=demo` creates `my_feed`.

use std::{
    collections::BTreeMap,
    env,
    io::ErrorKind,
    path::{Path, PathBuf},
};

use common_nix_store::Digest;
use serde::{Deserialize, Serialize};

use crate::{TickSource, demo, feed, source::SourceError};

/// Environment variable holding the config file path.
pub const CONFIG_ENV: &str = "TICKDATA_CONFIG";
/// Environment variable holding the enabled source names.
pub const SOURCES_ENV: &str = "TICKDATA_SOURCES";
/// Environment variable holding the default source name.
pub const DEFAULT_SOURCE_ENV: &str = "TICKDATA_DEFAULT_SOURCE";
/// Environment variable prefix for per-source settings.
pub const SOURCE_ENV_PREFIX: &str = "TICKDATA_SOURCE_";

/// Effective configuration: one entry per configured source.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    /// Source name to definition.
    #[serde(default)]
    pub sources: BTreeMap<String, SourceConfig>,

    /// Source selected when the caller names none.
    ///
    /// Filled from `TICKDATA_DEFAULT_SOURCE`; not part of the file format.
    #[serde(skip)]
    pub default_source: Option<String>,

    /// File this configuration was read from, if any.
    #[serde(skip)]
    pub path: Option<PathBuf>,
}

/// One source definition.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SourceConfig {
    /// Implementation to build.
    pub kind: String,

    /// Kind-specific settings; unknown keys are preserved for the kind.
    #[serde(flatten)]
    pub options: toml::Table,
}

/// Configuration could not be read, parsed, or turned into a source.
#[derive(Debug, derive_more::Display, derive_more::Error)]
pub enum ConfigError {
    /// The config file exists but cannot be read.
    #[display("cannot read config file {path:?}")]
    Read {
        /// Path that was attempted.
        path: PathBuf,
        /// Underlying I/O failure.
        #[error(source)]
        source: std::io::Error,
    },

    /// The config file is not valid TOML or does not match the schema.
    #[display("cannot parse config")]
    Parse(toml::de::Error),

    /// A source names a kind this build does not provide.
    #[display("unknown tick source kind `{kind}` (known kinds: {supported})")]
    UnknownKind {
        /// Kind as configured.
        kind: String,
        /// Comma-separated list of known kinds.
        supported: String,
    },

    /// A caller or `TICKDATA_SOURCES` names a source that is not configured.
    #[display("unknown tick source `{name}`")]
    UnknownSource {
        /// Name as requested.
        name: String,
    },

    /// An environment-created source has no `KIND`.
    #[display("tick source `{name}` has no kind")]
    MissingKind {
        /// Source name.
        name: String,
    },

    /// Nothing is configured, so there is no default source.
    #[display("no tick sources are configured")]
    NoSources,

    /// The source implementation rejected its settings.
    #[display("{_0}")]
    Source(SourceError),

    /// A `TICKDATA_*` variable is malformed.
    #[display("invalid environment variable `{name}`: {message}")]
    Environment {
        /// Variable name.
        name: String,
        /// What the variable should look like.
        message: String,
    },
}

impl From<toml::de::Error> for ConfigError {
    fn from(error: toml::de::Error) -> Self {
        Self::Parse(error)
    }
}

impl From<SourceError> for ConfigError {
    fn from(error: SourceError) -> Self {
        Self::Source(error)
    }
}

impl Config {
    /// Parse TOML text into a configuration.
    ///
    /// Does not read the environment; use [`Config::load`] for that.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::Parse`] when the text is not valid TOML or a
    /// source has no `kind`.
    pub fn parse(text: &str) -> Result<Self, ConfigError> {
        toml::from_str(text).map_err(ConfigError::from)
    }

    /// Load the configuration the process should use.
    ///
    /// Searches, in order: `TICKDATA_CONFIG`, `$XDG_CONFIG_HOME/tickdata/config.toml`,
    /// `$HOME/.config/tickdata/config.toml`. A missing file in the default
    /// location is an empty configuration; a missing file that the caller or
    /// `TICKDATA_CONFIG` named is an error. Environment variables are applied
    /// afterwards.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::Read`] for an explicitly named file that cannot
    /// be read, and any error from [`Config::load_from`].
    pub fn load() -> Result<Self, ConfigError> {
        Self::load_from(None)
    }

    /// Load a named config file, or the resolved default when `path` is `None`.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::Read`] for an unreadable file,
    /// [`ConfigError::Parse`] for invalid TOML, and [`ConfigError::Environment`]
    /// or [`ConfigError::UnknownSource`] for a conflicting environment.
    pub fn load_from(path: Option<&Path>) -> Result<Self, ConfigError> {
        let explicit = path.is_some() || env::var_os(CONFIG_ENV).is_some();
        let resolved = resolve_path(path);

        let mut config = match &resolved {
            Some(resolved) => match std::fs::read_to_string(resolved) {
                Ok(text) => {
                    let mut config = Self::parse(&text)?;
                    config.path = Some(resolved.clone());
                    config
                }
                Err(error) if !explicit && error.kind() == ErrorKind::NotFound => Self::default(),
                Err(source) => {
                    return Err(ConfigError::Read {
                        path: resolved.clone(),
                        source,
                    });
                }
            },
            None => Self::default(),
        };

        // `env::vars` panics on a variable that is not valid Unicode; a
        // malformed variable from another program must not take the
        // configuration path down.
        config.apply_env_vars(env::vars_os().filter_map(|(key, value)| {
            Some((key.into_string().ok()?, value.into_string().ok()?))
        }))?;
        tracing::debug!(
            path = ?config.path,
            sources = config.sources.len(),
            "resolved tickdata configuration"
        );
        Ok(config)
    }

    /// Apply `TICKDATA_*` variables to this configuration.
    ///
    /// Takes the variables as an iterator so tests and embedders can supply
    /// them without touching the process environment.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::Environment`] for a malformed variable,
    /// [`ConfigError::MissingKind`] for a source created without `KIND`, and
    /// [`ConfigError::UnknownSource`] for a name in `TICKDATA_SOURCES` or
    /// `TICKDATA_DEFAULT_SOURCE` that no source defines.
    pub fn apply_env_vars<I>(&mut self, vars: I) -> Result<(), ConfigError>
    where
        I: IntoIterator<Item = (String, String)>,
    {
        let mut enabled = None;
        let mut default_source = None;
        // Environment names are upper-cased and may lose characters, so keep
        // the mapping back to the configured spelling. Two names that encode
        // to one segment are only a problem once a variable picks it, so the
        // collision is recorded rather than rejected here.
        let mut names = BTreeMap::new();
        let mut ambiguous = BTreeMap::new();
        for name in self.sources.keys() {
            let segment = env_segment(name);
            if let Some(previous) = names.insert(segment.clone(), name.clone()) {
                ambiguous.insert(segment, (previous, name.clone()));
            }
        }

        for (key, value) in vars {
            match key.as_str() {
                SOURCES_ENV => {
                    let listed = split_list(&value);
                    // A shell forwards an unset variable as an empty string;
                    // dropping every source there would be a silent surprise.
                    if !listed.is_empty() {
                        enabled = Some(listed);
                    }
                }
                DEFAULT_SOURCE_ENV => default_source = Some(value),
                _ => {
                    let Some(rest) = key.strip_prefix(SOURCE_ENV_PREFIX) else {
                        continue;
                    };
                    let Some((segment, option)) = rest.rsplit_once("__") else {
                        return Err(ConfigError::Environment {
                            name: key,
                            message: format!("expected {SOURCE_ENV_PREFIX}<NAME>__<OPTION>"),
                        });
                    };
                    if segment.is_empty() || option.is_empty() {
                        return Err(ConfigError::Environment {
                            name: key,
                            message: format!("expected {SOURCE_ENV_PREFIX}<NAME>__<OPTION>"),
                        });
                    }
                    if let Some((first, second)) = ambiguous.get(segment) {
                        return Err(ambiguous_segment(&key, segment, first, second));
                    }

                    let name = names
                        .entry(segment.to_owned())
                        .or_insert_with(|| segment.to_ascii_lowercase())
                        .clone();
                    let source = self.sources.entry(name).or_insert_with(|| SourceConfig {
                        kind: String::new(),
                        options: toml::Table::new(),
                    });
                    if option.eq_ignore_ascii_case("KIND") {
                        source.kind = value;
                    } else {
                        source
                            .options
                            .insert(option.to_ascii_lowercase(), toml::Value::String(value));
                    }
                }
            }
        }

        // Filter first: a source that the enabled list drops must not fail
        // the run for a half-finished environment definition.
        if let Some(enabled) = enabled {
            let mut keep = Vec::with_capacity(enabled.len());
            for name in enabled {
                keep.push(resolve_name(
                    &self.sources,
                    &names,
                    &ambiguous,
                    SOURCES_ENV,
                    name,
                )?);
            }
            self.sources.retain(|name, _| keep.contains(name));
        }

        for (name, source) in &self.sources {
            if source.kind.is_empty() {
                return Err(ConfigError::MissingKind { name: name.clone() });
            }
        }

        if let Some(name) = default_source {
            self.default_source = Some(resolve_name(
                &self.sources,
                &names,
                &ambiguous,
                DEFAULT_SOURCE_ENV,
                name,
            )?);
        }

        Ok(())
    }

    /// Build the source configured under `name`.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::UnknownSource`] for an unknown name,
    /// [`ConfigError::UnknownKind`] for a kind this build does not provide, and
    /// [`ConfigError::Source`] when the kind rejects its settings.
    pub fn build_source(&self, name: &str) -> Result<Box<dyn TickSource>, ConfigError> {
        self.build_source_with_inputs(name, None, None, false)
    }

    /// Build a source over a file list the caller already expanded.
    ///
    /// The cache key and the read must name the same files, so a file-backed
    /// kind takes the list instead of expanding its globs again, and `digest` is
    /// that key: it names the source's tick entry, so a series that was parsed
    /// before answers as columns instead of a file read.  `write_ticks` says
    /// whether a fresh parse writes that tick entry; bar loads leave it false.
    pub(crate) fn build_source_with_inputs(
        &self,
        name: &str,
        inputs: Option<&[PathBuf]>,
        digest: Option<&Digest>,
        write_ticks: bool,
    ) -> Result<Box<dyn TickSource>, ConfigError> {
        let config = self
            .sources
            .get(name)
            .ok_or_else(|| ConfigError::UnknownSource {
                name: name.to_owned(),
            })?;

        match config.kind.as_str() {
            demo::KIND => Ok(Box::new(demo::DemoSource::from_config(name, config)?)),
            feed::KIND => match inputs {
                Some(files) => Ok(Box::new(feed::FileSource::from_inputs(
                    name,
                    config,
                    files,
                    digest,
                    write_ticks,
                )?)),
                None => Ok(Box::new(feed::FileSource::from_config(name, config)?)),
            },
            kind => Err(ConfigError::UnknownKind {
                kind: kind.to_owned(),
                supported: crate::SOURCE_KINDS.join(", "),
            }),
        }
    }

    /// Build the default source: `TICKDATA_DEFAULT_SOURCE`, else the first name.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::NoSources`] when nothing is configured, plus the
    /// errors of [`Config::build_source`].
    pub fn build_default_source(&self) -> Result<Box<dyn TickSource>, ConfigError> {
        let name = self
            .default_source_name()
            .ok_or(ConfigError::NoSources)?
            .to_owned();
        self.build_source(&name)
    }

    /// Name of the default source, if one exists.
    #[must_use]
    pub fn default_source_name(&self) -> Option<&str> {
        self.default_source
            .as_deref()
            .or_else(|| self.sources.keys().next().map(String::as_str))
    }

    /// Pick the requested source name, falling back to the default.
    #[must_use]
    pub fn select_source<'a>(&'a self, requested: Option<&'a str>) -> Option<&'a str> {
        requested.or_else(|| self.default_source_name())
    }
}

/// Resolve the config path without reading it.
///
/// Returns `None` when no location is configured and neither `XDG_CONFIG_HOME`
/// nor `HOME` is set.
#[must_use]
pub fn resolve_path(explicit: Option<&Path>) -> Option<PathBuf> {
    if let Some(path) = explicit {
        return Some(path.to_path_buf());
    }
    if let Some(path) = env::var_os(CONFIG_ENV) {
        return Some(PathBuf::from(path));
    }

    // A relative XDG_CONFIG_HOME is invalid per the XDG spec; ignore it rather
    // than resolving it against an unrelated working directory.
    let base = env::var_os("XDG_CONFIG_HOME")
        .map(PathBuf::from)
        .filter(|path| path.is_absolute())
        .or_else(|| env::var_os("HOME").map(|home| PathBuf::from(home).join(".config")))?;
    Some(base.join("tickdata").join("config.toml"))
}

/// Encode a source name for use in an environment variable.
#[must_use]
pub fn env_segment(name: &str) -> String {
    name.chars()
        .map(|character| {
            if character.is_ascii_alphanumeric() {
                character.to_ascii_uppercase()
            } else {
                '_'
            }
        })
        .collect()
}

/// Resolve an exact configured name or its upper-cased environment spelling.
fn resolve_name(
    sources: &BTreeMap<String, SourceConfig>,
    names: &BTreeMap<String, String>,
    ambiguous: &BTreeMap<String, (String, String)>,
    variable: &str,
    name: String,
) -> Result<String, ConfigError> {
    if sources.contains_key(&name) {
        return Ok(name);
    }
    let segment = env_segment(&name);
    if let Some((first, second)) = ambiguous.get(&segment) {
        return Err(ambiguous_segment(variable, &segment, first, second));
    }
    names
        .get(&segment)
        // The enabled list may already have dropped the source this name
        // resolves to, which makes it unknown for this run.
        .filter(|name| sources.contains_key(*name))
        .cloned()
        .ok_or(ConfigError::UnknownSource { name })
}

/// The error for a variable that names a segment two sources encode to.
fn ambiguous_segment(variable: &str, segment: &str, first: &str, second: &str) -> ConfigError {
    ConfigError::Environment {
        name: variable.to_owned(),
        message: format!(
            "source names `{first}` and `{second}` both encode to `{segment}`; rename one so the \
             environment spelling is unique"
        ),
    }
}

fn split_list(value: &str) -> Vec<String> {
    value
        .split(',')
        .map(str::trim)
        .filter(|item| !item.is_empty())
        .map(str::to_owned)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn vars(items: &[(&str, &str)]) -> Vec<(String, String)> {
        items
            .iter()
            .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
            .collect()
    }

    #[test]
    fn env_overrides_file_options_and_creates_new_sources() {
        let mut config =
            Config::parse("[sources.demo]\nkind = \"demo\"\nsymbol = \"FILE\"\n").expect("parse");

        config
            .apply_env_vars(vars(&[
                ("TICKDATA_SOURCE_DEMO__SYMBOL", "ENV"),
                ("TICKDATA_SOURCE_MY_FEED__KIND", "demo"),
                ("TICKDATA_SOURCE_MY_FEED__COUNT", "2"),
                ("TICKDATA_SOURCES", "demo, my_feed"),
                ("TICKDATA_DEFAULT_SOURCE", "my_feed"),
            ]))
            .expect("apply env");

        assert_eq!(config.sources.len(), 2);
        assert_eq!(
            config.sources["demo"].options["symbol"].as_str(),
            Some("ENV")
        );
        assert_eq!(config.sources["my_feed"].kind, "demo");
        assert_eq!(config.default_source_name(), Some("my_feed"));

        let ticks = config
            .build_source("my_feed")
            .expect("build")
            .collect::<Result<Vec<_>, _>>()
            .expect("ticks");
        assert_eq!(ticks.len(), 2);
    }

    #[test]
    fn an_environment_created_source_without_kind_is_an_error() {
        let mut config = Config::default();
        let error = config
            .apply_env_vars(vars(&[("TICKDATA_SOURCE_NEW__SYMBOL", "ES")]))
            .expect_err("missing kind");

        assert!(matches!(error, ConfigError::MissingKind { name } if name == "new"));
    }

    #[test]
    fn enabled_list_rejects_an_unknown_name() {
        let mut config = Config::parse("[sources.demo]\nkind = \"demo\"\n").expect("parse");
        let error = config
            .apply_env_vars(vars(&[("TICKDATA_SOURCES", "demo,missing")]))
            .expect_err("unknown source");

        assert!(matches!(error, ConfigError::UnknownSource { name } if name == "missing"));
    }

    #[test]
    fn a_malformed_source_variable_is_an_error() {
        let mut config = Config::default();
        let error = config
            .apply_env_vars(vars(&[("TICKDATA_SOURCE_DEMO", "demo")]))
            .expect_err("malformed variable");

        assert!(matches!(error, ConfigError::Environment { .. }));
    }

    #[test]
    fn unknown_top_level_keys_are_rejected() {
        let error = Config::parse("[source.demo]\nkind = \"demo\"\n").expect_err("table typo");

        assert!(matches!(error, ConfigError::Parse(_)));
    }

    #[test]
    fn source_lists_accept_the_environment_spelling() {
        let mut config = Config::default();
        config
            .apply_env_vars(vars(&[
                ("TICKDATA_SOURCE_MY_FEED__KIND", "demo"),
                ("TICKDATA_SOURCES", "MY_FEED"),
                ("TICKDATA_DEFAULT_SOURCE", "MY_FEED"),
            ]))
            .expect("upper-cased names resolve");

        assert_eq!(config.default_source_name(), Some("my_feed"));
    }

    #[test]
    fn two_source_names_with_the_same_env_segment_are_fine_until_one_is_named() {
        let text = "[sources.my-feed]\nkind = \"demo\"\n[sources.my_feed]\nkind = \"demo\"\n";

        // No variable picks the shared spelling, so the file loads untouched.
        let mut config = Config::parse(text).expect("parse");
        config
            .apply_env_vars(vars(&[]))
            .expect("an unused collision is not an error");
        assert_eq!(config.sources.len(), 2);

        let mut config = Config::parse(text).expect("parse");
        let error = config
            .apply_env_vars(vars(&[("TICKDATA_SOURCE_MY_FEED__SYMBOL", "ES")]))
            .expect_err("ambiguous env segment");

        assert!(matches!(
            error,
            ConfigError::Environment { name, .. } if name == "TICKDATA_SOURCE_MY_FEED__SYMBOL"
        ));
    }

    #[test]
    fn a_default_source_dropped_by_the_enabled_list_is_an_error() {
        let mut config =
            Config::parse("[sources.demo]\nkind = \"demo\"\n[sources.other]\nkind = \"demo\"\n")
                .expect("parse");
        let error = config
            .apply_env_vars(vars(&[
                ("TICKDATA_SOURCES", "demo"),
                ("TICKDATA_DEFAULT_SOURCE", "other"),
            ]))
            .expect_err("the default source is no longer configured");

        assert!(matches!(error, ConfigError::UnknownSource { name } if name == "other"));
    }

    #[test]
    fn an_empty_enabled_list_keeps_every_source() {
        let mut config = Config::parse("[sources.demo]\nkind = \"demo\"\n").expect("parse");
        config
            .apply_env_vars(vars(&[("TICKDATA_SOURCES", "")]))
            .expect("an unset variable arrives empty");

        assert_eq!(config.sources.len(), 1);
    }

    #[test]
    fn a_filtered_source_does_not_need_a_kind() {
        let mut config = Config::default();
        config
            .apply_env_vars(vars(&[
                ("TICKDATA_SOURCE_KEEP__KIND", "demo"),
                ("TICKDATA_SOURCE_EXTRA__SYMBOL", "X"),
                ("TICKDATA_SOURCES", "keep"),
            ]))
            .expect("filter drops the incomplete source");

        assert_eq!(config.sources.len(), 1);
        assert!(config.sources.contains_key("keep"));
    }

    #[test]
    fn building_an_unknown_kind_names_the_known_kinds() {
        let config = Config::parse("[sources.x]\nkind = \"nope\"\n").expect("parse");
        let Err(error) = config.build_source("x") else {
            panic!("unknown kind must fail");
        };

        assert!(
            matches!(error, ConfigError::UnknownKind { kind, supported } if kind == "nope" && supported == "demo, files")
        );
    }
}
