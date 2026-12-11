//! Reading one source's untyped option table.
//!
//! A source definition carries `kind` plus whatever the kind needs; the table is
//! `toml::Value` because the file, the environment and the bindings all fill it
//! differently.  These helpers are the one place a value is type-checked, so two
//! kinds cannot disagree about what `count = "5"` means.
//!
//! An environment variable reaches a source as a string and TOML spells a whole
//! number as an integer, so a number reads either.  Every rejection names the
//! key and what the kind expected.

use crate::{config::SourceConfig, source::SourceError};

/// The raw value of `key`, if the table names it.
#[must_use]
pub fn value<'a>(config: &'a SourceConfig, key: &str) -> Option<&'a toml::Value> {
    config.options.get(key)
}

/// A string option.
///
/// # Errors
///
/// [`SourceError::InvalidOption`] when the value is not a string.
pub fn string<'a>(config: &'a SourceConfig, key: &str) -> Result<Option<&'a str>, SourceError> {
    value(config, key).map_or(Ok(None), |value| {
        value
            .as_str()
            .map(Some)
            .ok_or_else(|| SourceError::invalid_option(key, "expected a string"))
    })
}

/// A list-of-strings option, or a single string as a one-element list.
///
/// # Errors
///
/// [`SourceError::InvalidOption`] when the value is neither.
pub fn strings(config: &SourceConfig, key: &str) -> Result<Vec<String>, SourceError> {
    match value(config, key) {
        None => Ok(Vec::new()),
        Some(toml::Value::Array(items)) => items
            .iter()
            .map(|item| {
                item.as_str()
                    .map(str::to_owned)
                    .ok_or_else(|| SourceError::invalid_option(key, "expected an array of strings"))
            })
            .collect(),
        Some(value) => value
            .as_str()
            .map(|text| vec![text.to_owned()])
            .ok_or_else(|| SourceError::invalid_option(key, "expected an array of strings")),
    }
}

/// A number option: a TOML float, integer or numeric string.
///
/// # Errors
///
/// [`SourceError::InvalidOption`] when the value is not a number.
pub fn number(config: &SourceConfig, key: &str, default: f64) -> Result<f64, SourceError> {
    let parsed = match value(config, key) {
        None => return Ok(default),
        Some(toml::Value::Float(value)) => *value,
        Some(value) => value
            .as_integer()
            .map(|integer| integer.to_string())
            .or_else(|| value.as_str().map(str::to_owned))
            .and_then(|text| text.parse().ok())
            .ok_or_else(|| SourceError::invalid_option(key, "expected a number"))?,
    };
    if parsed.is_finite() {
        Ok(parsed)
    } else {
        Err(SourceError::invalid_option(key, "expected a finite number"))
    }
}

/// An integer option.
///
/// # Errors
///
/// [`SourceError::InvalidOption`] when the value is not an integer.
pub fn integer(config: &SourceConfig, key: &str, default: i64) -> Result<i64, SourceError> {
    match value(config, key) {
        None => Ok(default),
        Some(toml::Value::Integer(value)) => Ok(*value),
        Some(value) => value
            .as_str()
            .and_then(|text| text.parse().ok())
            .ok_or_else(|| SourceError::invalid_option(key, "expected an integer")),
    }
}

/// A non-negative integer option.
///
/// # Errors
///
/// [`SourceError::InvalidOption`] when the value is not a non-negative integer.
pub fn unsigned(config: &SourceConfig, key: &str, default: usize) -> Result<usize, SourceError> {
    let value = integer(config, key, i64::try_from(default).unwrap_or(i64::MAX))?;
    usize::try_from(value)
        .map_err(|_| SourceError::invalid_option(key, "expected a non-negative integer"))
}

/// Reject a key the kind does not read, so a typo fails instead of silently
/// doing nothing.
///
/// # Errors
///
/// [`SourceError::InvalidOption`] naming the first unknown key.
pub fn reject_unknown(config: &SourceConfig, known: &[&str]) -> Result<(), SourceError> {
    for key in config.options.keys() {
        if !known.contains(&key.as_str()) {
            return Err(SourceError::invalid_option(key, "unknown option"));
        }
    }
    Ok(())
}
