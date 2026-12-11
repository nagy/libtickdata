//! Loading a bar series: cache first, then the chain rung, then the ticks.
//!
//! The cache is transparent: a hit returns exactly the bars aggregation would
//! produce, and every failure on the cache side is a miss.  A write happens on
//! the way past, so the next process does not aggregate at all.
//!
//! [`load_bars`] aggregates **chained**: it builds each timeframe from the largest
//! standard rung that tiles it exactly (see [`chain_sub_timeframe`]), then
//! aggregates that result up.  The output matches a direct tick aggregation, and
//! one cold load pre-warms the whole divisibility chain in the cache.

use crate::{
    bar::{OhlcvBar, aggregate, aggregate_bars},
    cache,
    config::{Config, ConfigError},
    source::SourceError,
    tick::Timestamp,
    timeframe::{Timeframe, chain_sub_timeframe},
};

/// A bar series could not be loaded.
#[derive(Debug, derive_more::Display, derive_more::Error, derive_more::From)]
pub enum LoadError {
    /// The configuration has no such source, or the kind refused its settings.
    #[display("{_0}")]
    Config(#[from] ConfigError),

    /// The source failed, or a tick could not become a bar.
    #[display("{_0}")]
    Bar(#[from] crate::bar::BarError),
}

impl From<SourceError> for LoadError {
    fn from(error: SourceError) -> Self {
        Self::Bar(crate::bar::BarError::from(error))
    }
}

/// Load the bars of one configured source at `timeframe`.
///
/// A cache hit returns the stored series.  On a miss the series is aggregated
/// (from a smaller cached rung when one tiles the timeframe) and written back.
///
/// # Errors
///
/// Returns [`LoadError::Config`] when the source cannot be built, and
/// [`LoadError::Bar`] when the source or one of its ticks fails.
///
/// # Examples
///
/// ```no_run
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// use tickdata::{Config, Timeframe, load_bars};
///
/// let config = Config::load()?;
/// let bars = load_bars(&config, "demo", Timeframe::Minutes(1))?;
/// println!("{} bars", bars.len());
/// # Ok(())
/// # }
/// ```
pub fn load_bars(
    config: &Config,
    name: &str,
    timeframe: Timeframe,
) -> Result<Vec<OhlcvBar>, LoadError> {
    let source = config
        .sources
        .get(name)
        .ok_or_else(|| ConfigError::UnknownSource {
            name: name.to_owned(),
        })?;
    // The digest is a content hash of every file a source reads, so a run with
    // the cache switched off must not pay for one; the direct path it takes has
    // no key to compute.
    if !cache::cache_enabled() {
        return load_bars_uncached(config, name, timeframe);
    }
    let Some(digest) = cache::source_digest(name, source) else {
        // A file-backed source whose files cannot be hashed has no key, so no
        // entry can be read or written for it.  The direct path still answers,
        // and `build_source` reports the real failure.
        return load_bars_uncached(config, name, timeframe);
    };
    load_bars_inner(config, name, timeframe, &digest)
}

/// Load the bars of one configured source, reading and writing no cache.
///
/// The direct path: the series is aggregated from ticks, never from a cached rung.
/// Useful for a one-off read, or on a machine where the cache is not wanted.
///
/// # Errors
///
/// The same failures as [`load_bars`], minus any cache failure (there are none to
/// have).
pub fn load_bars_uncached(
    config: &Config,
    name: &str,
    timeframe: Timeframe,
) -> Result<Vec<OhlcvBar>, LoadError> {
    let mut source = config.build_source(name)?;
    Ok(aggregate(&mut source, timeframe)?)
}

/// The edges of the cached series: the first bar's open and the last bar's close.
///
/// Reads the cache only.  `None` on a miss, an unknown source, or a store that is
/// not there — the caller then loads the bars to learn the same two instants.
#[must_use]
pub fn bars_extent(
    config: &Config,
    name: &str,
    timeframe: Timeframe,
) -> Option<(Timestamp, Timestamp)> {
    let source = config.sources.get(name)?;
    let digest = cache::source_digest(name, source)?;
    let (open, close) = cache::try_load_extent(&digest, timeframe)?;
    Some((instant(open)?, instant(close)?))
}

/// A nanosecond count as an instant.
fn instant(nanos: i64) -> Option<Timestamp> {
    Timestamp::from_nanosecond(i128::from(nanos)).ok()
}

/// [`load_bars`] with the digest already computed, so one cold load hashes the
/// source definition once instead of once per rung.
fn load_bars_inner(
    config: &Config,
    name: &str,
    timeframe: Timeframe,
    digest: &[u8; 32],
) -> Result<Vec<OhlcvBar>, LoadError> {
    if let Some(bars) = cache::try_load(digest, timeframe) {
        return Ok(bars);
    }
    // A rung only pays when its own entry may hit; with no store it is a second
    // pass over bars nobody will keep.
    if cache::cache_store().is_some()
        && let Some(sub) = chain_sub_timeframe(timeframe)
    {
        let sub_bars = load_bars_inner(config, name, sub, digest)?;
        let bars = aggregate_bars(sub_bars, timeframe)?;
        cache::store_cached(digest, timeframe, &bars);
        return Ok(bars);
    }
    let mut source = config.build_source(name)?;
    let bars = aggregate(&mut source, timeframe)?;
    cache::store_cached(digest, timeframe, &bars);
    Ok(bars)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A config with one synthetic source; the demo source is deterministic, so
    /// two loads see the same ticks.
    fn config() -> Config {
        Config::parse(
            r#"
            [sources.demo]
            kind = "demo"
            symbol = "ES"
            count = 600
            interval_ms = 1000
            "#,
        )
        .expect("a valid config")
    }

    #[test]
    fn an_unknown_source_is_named() {
        let error = load_bars(&config(), "nope", Timeframe::Minutes(1)).unwrap_err();
        assert!(error.to_string().contains("nope"), "{error}");
    }

    #[test]
    fn the_uncached_load_is_the_direct_aggregation() {
        let config = config();
        let mut source = config.build_source("demo").unwrap();
        let ticks = aggregate(&mut source, Timeframe::Minutes(1)).unwrap();
        let bars = load_bars_uncached(&config, "demo", Timeframe::Minutes(1)).unwrap();
        assert_eq!(bars, ticks);
    }

    #[test]
    fn a_chained_load_matches_the_direct_one() {
        let config = config();
        let direct = load_bars_uncached(&config, "demo", Timeframe::Minutes(5)).unwrap();
        let chained = load_bars(&config, "demo", Timeframe::Minutes(5)).unwrap();
        assert_eq!(chained, direct);
        assert_ne!(direct.len(), 0);
    }

    #[test]
    fn the_extent_is_the_first_open_and_the_last_close() {
        let config = config();
        let bars = load_bars(&config, "demo", Timeframe::Minutes(1)).unwrap();
        assert_eq!(
            bars_extent(&config, "demo", Timeframe::Minutes(1)),
            Some((bars[0].ts_open, bars[bars.len() - 1].ts_close))
        );
    }
}
