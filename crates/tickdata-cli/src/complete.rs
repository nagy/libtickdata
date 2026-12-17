//! Dynamic shell-completion candidates for configured sources and timeframes.

use std::ffi::OsStr;

use clap_complete::CompletionCandidate;
use tickdata::Config;

/// Timeframes accepted by the CLI, with the descriptions shown by completion.
const TIMEFRAMES: &[(&str, &str)] = &[
    ("30s", "30 seconds"),
    ("1m", "1 minute"),
    ("5m", "5 minutes"),
    ("15m", "15 minutes"),
    ("1h", "1 hour"),
    ("4h", "4 hours"),
    ("1d", "1 day"),
    ("1w", "1 week"),
    ("M15", "15 minutes (label form)"),
    ("H1", "1 hour (label form)"),
    ("D1", "1 day (label form)"),
    ("W1", "1 week (label form)"),
];

/// Configured source names from the default config resolution.
///
/// Completion never fails hard: a missing or invalid config yields no
/// candidates. The typed prefix is filtered here because not every shell does
/// it for custom value completers.
pub fn source_completer(current: &OsStr) -> Vec<CompletionCandidate> {
    let Some(word) = current.to_str() else {
        return Vec::new();
    };
    let Ok(config) = Config::load_from(None) else {
        return Vec::new();
    };
    config
        .sources
        .iter()
        .filter(|(name, _)| name.starts_with(word))
        .map(|(name, source)| CompletionCandidate::new(name).help(Some(source.kind.clone().into())))
        .collect()
}

/// Accepted timeframe spellings matching the typed prefix.
pub fn timeframe_completer(current: &OsStr) -> Vec<CompletionCandidate> {
    let Some(word) = current.to_str() else {
        return Vec::new();
    };
    TIMEFRAMES
        .iter()
        .filter(|(value, _)| value.starts_with(word))
        .map(|(value, help)| CompletionCandidate::new(*value).help(Some((*help).into())))
        .collect()
}
