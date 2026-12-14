//! Loading a bar series: cache first, then the chain rung, then the ticks.
//!
//! The cache is transparent: a hit returns exactly the bars aggregation would
//! produce — including the count of input rows the read skipped — and every
//! failure on the cache side is a miss.  A write happens on the way past, so the
//! next process does not aggregate at all.
//!
//! A miss aggregates from the source's tick series, which has an entry of its
//! own: the first run parses and sorts the files once and stores the columns, so
//! a later timeframe maps the series and folds it into bars instead of reading
//! the files again.
//!
//! [`load_bars`] aggregates **chained**: it builds each timeframe from the largest
//! standard rung that tiles it exactly (see [`chain_sub_timeframe`]), then
//! aggregates that result up.  The output matches a direct tick aggregation, and
//! one cold load pre-warms the whole divisibility chain in the cache.
//!
//! Within one process, bar series are memoized per source and timeframe beside
//! the tick series, validated by content digest or file stamps.  Concurrent
//! loads of one series coalesce around a leader that yields to rayon.

use std::{path::PathBuf, sync::Arc};

use crate::{
    bar::{BarError, OhlcvBar, aggregate, aggregate_bars, aggregate_columns},
    cache,
    config::{Config, ConfigError, SourceConfig},
    feed,
    fingerprint::{self, Fingerprint},
    session, shared_load,
    source::{SourceError, TickSource},
    tick::Timestamp,
    timeframe::{Timeframe, chain_sub_timeframe},
};

/// A loaded series, and what reading it could not use.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct BarSeries {
    /// The bars, in time order.
    pub bars: Vec<OhlcvBar>,
    /// Input rows the source skipped as malformed.
    pub skipped: u64,
}

impl BarSeries {
    /// How many bars the series holds.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.bars.len()
    }

    /// Whether the series holds no bar.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.bars.is_empty()
    }

    /// The bars, in time order.
    pub fn iter(&self) -> std::slice::Iter<'_, OhlcvBar> {
        self.bars.iter()
    }

    /// The bars, giving up the count.
    #[must_use]
    pub fn into_bars(self) -> Vec<OhlcvBar> {
        self.bars
    }
}

impl<'a> IntoIterator for &'a BarSeries {
    type Item = &'a OhlcvBar;
    type IntoIter = std::slice::Iter<'a, OhlcvBar>;

    fn into_iter(self) -> Self::IntoIter {
        self.bars.iter()
    }
}

impl IntoIterator for BarSeries {
    type Item = OhlcvBar;
    type IntoIter = std::vec::IntoIter<OhlcvBar>;

    fn into_iter(self) -> Self::IntoIter {
        self.bars.into_iter()
    }
}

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

/// Why a cached bar extent could not be read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, derive_more::Display, derive_more::Error)]
pub enum ExtentError {
    /// The bar cache is switched off.
    #[display("the bar cache is disabled")]
    CacheDisabled,

    /// No Nix store is available to hold entries.
    #[display("no Nix store is available")]
    NoStore,

    /// The source is not configured.
    #[display("the source is not configured")]
    UnknownSource,

    /// The source's files cannot be read or hashed, so it has no cache key.
    #[display("the source has no cache key because its files cannot be read or hashed")]
    NoKey,

    /// The cache has no entry for this series.
    #[display("no entry holds this series")]
    NoEntry,
}

impl From<SourceError> for LoadError {
    fn from(error: SourceError) -> Self {
        Self::Bar(crate::bar::BarError::from(error))
    }
}

/// Load the bars of one configured source at `timeframe`.
///
/// A cache hit returns the stored series and the count of skipped rows it was
/// written with.  On a miss the series is aggregated (from a smaller cached rung
/// when one tiles the timeframe) and written back.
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
/// let series = load_bars(&config, "demo", Timeframe::Minutes(1))?;
/// println!(
///     "{} bars, {} rows skipped",
///     series.bars.len(),
///     series.skipped
/// );
/// # Ok(())
/// # }
/// ```
pub fn load_bars(
    config: &Config,
    name: &str,
    timeframe: Timeframe,
) -> Result<BarSeries, LoadError> {
    let source = config
        .sources
        .get(name)
        .ok_or_else(|| ConfigError::UnknownSource {
            name: name.to_owned(),
        })?;
    // Expand a file kind's globs once: the digest and the read must name the
    // same files.  An expansion failure leaves no list, so the direct path
    // reports it through `build_source`.
    let inputs: Option<Vec<PathBuf>> = if source.kind == feed::KIND {
        feed::inputs(source).ok()
    } else {
        None
    };
    // The digest is a content hash of every file a source reads, so a run with
    // the cache switched off must not pay for one; the direct path it takes has
    // no key to compute.
    let digest = if cache::cache_enabled() {
        cache::source_digest_with(name, source, inputs.as_deref())
    } else {
        None
    };
    let Some(digest) = digest else {
        let identity = source_identity(name, source, inputs.as_deref(), None);
        return load_bars_direct(
            config,
            name,
            timeframe,
            inputs.as_deref(),
            identity.as_ref(),
        );
    };
    let identity = source_identity(name, source, inputs.as_deref(), Some(&digest));
    load_bars_inner(
        config,
        name,
        timeframe,
        &digest,
        inputs.as_deref(),
        identity.as_ref(),
    )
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
) -> Result<BarSeries, LoadError> {
    // The session memo still applies with the cache off, and it keys on the file
    // list, so a file-backed kind expands its globs here as well.
    let inputs = file_inputs(config, name);
    let identity = config
        .sources
        .get(name)
        .and_then(|source| source_identity(name, source, inputs.as_deref(), None));
    load_bars_direct(
        config,
        name,
        timeframe,
        inputs.as_deref(),
        identity.as_ref(),
    )
}

/// The edges of the cached series: the first bar's open and the last bar's close.
///
/// Reads the cache only.  `None` on a miss, an unknown source, or a store that is
/// not there — the caller then loads the bars to learn the same two instants.
/// Use [`bars_extent_result`] when the reason for a miss matters.
#[must_use]
pub fn bars_extent(
    config: &Config,
    name: &str,
    timeframe: Timeframe,
) -> Option<(Timestamp, Timestamp)> {
    bars_extent_result(config, name, timeframe).ok()
}

/// [`bars_extent`] that names why the cache could not answer.
///
/// # Errors
///
/// [`ExtentError::CacheDisabled`] when the cache is switched off,
/// [`ExtentError::NoStore`] when Nix is not installed, [`ExtentError::UnknownSource`]
/// for an unconfigured name, [`ExtentError::NoKey`] when a file source's files
/// cannot be read or hashed, and [`ExtentError::NoEntry`] when the store holds
/// no entry for the series.
pub fn bars_extent_result(
    config: &Config,
    name: &str,
    timeframe: Timeframe,
) -> Result<(Timestamp, Timestamp), ExtentError> {
    if !cache::cache_enabled() {
        return Err(ExtentError::CacheDisabled);
    }
    let source = config.sources.get(name).ok_or(ExtentError::UnknownSource)?;
    if cache::cache_store().is_none() {
        return Err(ExtentError::NoStore);
    }
    let inputs = if source.kind == feed::KIND {
        Some(feed::inputs(source).map_err(|_| ExtentError::NoKey)?)
    } else {
        None
    };
    let digest =
        cache::source_digest_with(name, source, inputs.as_deref()).ok_or(ExtentError::NoKey)?;
    let (open, close) = cache::try_load_extent(&digest, timeframe).ok_or(ExtentError::NoEntry)?;
    Ok((
        instant(open).ok_or(ExtentError::NoEntry)?,
        instant(close).ok_or(ExtentError::NoEntry)?,
    ))
}

/// A nanosecond count as an instant.
fn instant(nanos: i64) -> Option<Timestamp> {
    Timestamp::from_nanosecond(i128::from(nanos)).ok()
}

/// The identity an in-process bar memo uses: content digest or, without one,
/// the source definition, expanded file list and file stamps.
#[derive(Debug)]
struct SourceIdentity {
    key: Vec<u8>,
    stamps: Vec<Fingerprint>,
}

/// The memo identity of one source, when its inputs are known.
fn source_identity(
    name: &str,
    source: &SourceConfig,
    inputs: Option<&[PathBuf]>,
    digest: Option<&[u8; 32]>,
) -> Option<SourceIdentity> {
    if source.kind == feed::KIND {
        let files = inputs?;
        let mut key = Vec::with_capacity(39);
        if let Some(digest) = digest {
            key.extend_from_slice(b"digest\0");
            key.extend_from_slice(digest);
        } else {
            key.extend_from_slice(b"paths\0");
            key.extend_from_slice(&cache::source_path_key(name, source, files));
        }
        Some(SourceIdentity {
            key,
            stamps: fingerprint::of_paths(files),
        })
    } else {
        let digest = cache::source_digest_with(name, source, None)?;
        let mut key = Vec::with_capacity(39);
        key.extend_from_slice(b"source\0");
        key.extend_from_slice(&digest);
        Some(SourceIdentity {
            key,
            stamps: Vec::new(),
        })
    }
}

/// The gate key for one bar series, separate from any file-parse gate.
fn bar_gate(identity: &SourceIdentity, timeframe: Timeframe) -> Vec<u8> {
    let mut gate = Vec::with_capacity(identity.key.len() + 13);
    gate.extend_from_slice(b"bars\0");
    gate.extend_from_slice(&identity.key);
    gate.extend_from_slice(&timeframe.to_nanos().unwrap_or(0).to_le_bytes());
    gate
}

/// Return the memoized bar series when it exists, otherwise let one caller
/// load it while the others yield to rayon and recheck.
fn memoized_bars(
    identity: Option<&SourceIdentity>,
    timeframe: Timeframe,
    mut load: impl FnMut() -> Result<BarSeries, LoadError>,
) -> Result<BarSeries, LoadError> {
    let Some(identity) = identity else {
        return load();
    };
    loop {
        if let Some((bars, skipped)) = session::get_bars(&identity.key, &identity.stamps, timeframe)
        {
            return Ok(BarSeries {
                bars: (*bars).clone(),
                skipped,
            });
        }
        let Some(leader) = shared_load::take(bar_gate(identity, timeframe)) else {
            shared_load::wait_for_leader();
            continue;
        };
        if let Some((bars, skipped)) = session::get_bars(&identity.key, &identity.stamps, timeframe)
        {
            drop(leader);
            return Ok(BarSeries {
                bars: (*bars).clone(),
                skipped,
            });
        }
        let result = load();
        if let Ok(series) = &result {
            session::put_bars(
                identity.key.clone(),
                identity.stamps.clone(),
                timeframe,
                Arc::new(series.bars.clone()),
                series.skipped,
            );
        }
        drop(leader);
        return result;
    }
}

/// Load bars without the store, still using the in-process tick and bar memos.
fn load_bars_direct(
    config: &Config,
    name: &str,
    timeframe: Timeframe,
    inputs: Option<&[PathBuf]>,
    identity: Option<&SourceIdentity>,
) -> Result<BarSeries, LoadError> {
    memoized_bars(identity, timeframe, || {
        let mut source = config.build_source_with_inputs(name, inputs, None)?;
        let bars = aggregate_source(&mut source, timeframe)?;
        let skipped = source.skipped();
        Ok(BarSeries { bars, skipped })
    })
}

/// [`load_bars`] with the digest already computed, so one cold load hashes the
/// source definition once instead of once per rung.
fn load_bars_inner(
    config: &Config,
    name: &str,
    timeframe: Timeframe,
    digest: &[u8; 32],
    inputs: Option<&[PathBuf]>,
    identity: Option<&SourceIdentity>,
) -> Result<BarSeries, LoadError> {
    memoized_bars(identity, timeframe, || {
        if let Some((bars, skipped)) = cache::try_load(digest, timeframe) {
            return Ok(BarSeries { bars, skipped });
        }
        // A rung only pays when its own entry may hit; with no store it is a second
        // pass over bars nobody will keep.
        if cache::cache_store().is_some()
            && let Some(sub) = chain_sub_timeframe(timeframe)
        {
            let chained = load_bars_inner(config, name, sub, digest, inputs, identity)?;
            let bars = aggregate_bars(chained.bars, timeframe)?;
            cache::store_cached(digest, timeframe, &bars, chained.skipped);
            return Ok(BarSeries {
                bars,
                skipped: chained.skipped,
            });
        }
        let mut source = config.build_source_with_inputs(name, inputs, Some(digest))?;
        let bars = aggregate_source(&mut source, timeframe)?;
        let skipped = source.skipped();
        cache::store_cached(digest, timeframe, &bars, skipped);
        Ok(BarSeries { bars, skipped })
    })
}

/// Aggregate a source without building a row per tick it already holds.
fn aggregate_source(
    source: &mut Box<dyn TickSource>,
    timeframe: Timeframe,
) -> Result<Vec<OhlcvBar>, BarError> {
    if let Some(columns) = source.columns() {
        return aggregate_columns(columns, timeframe);
    }
    aggregate(&mut **source, timeframe)
}

/// The files a source reads, when it reads files.
///
/// `None` for any other kind, and for a file kind whose patterns do not expand —
/// building the source then reports the real failure.
fn file_inputs(config: &Config, name: &str) -> Option<Vec<PathBuf>> {
    let source = config.sources.get(name)?;
    if source.kind != feed::KIND {
        return None;
    }
    feed::inputs(source).ok()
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

    /// Eight threads aggregate one source at once, each inside the same rayon
    /// pool the aggregator itself uses.  They must all finish and all agree —
    /// no thread may wait on a lock whose holder needs the pool.
    #[test]
    fn concurrent_loads_agree() {
        use std::fmt::Write as _;

        let mut csv = String::from("timestamp,price,symbol\n");
        for minute in 0..120 {
            writeln!(
                csv,
                "2024-01-01T{:02}:{:02}:00Z,{},ES",
                minute / 60,
                minute % 60,
                100 + minute
            )
            .expect("writing to a String never fails");
        }
        let dir =
            std::env::temp_dir().join(format!("tickdata-bars-threads-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("a creatable scratch directory");
        let path = dir.join("ticks.csv");
        std::fs::write(&path, csv).expect("a written file");
        let config = Config::parse(&format!(
            "[sources.ticks]\nkind = \"files\"\npath = \"{}\"\n",
            path.display()
        ))
        .expect("a valid config");

        let pool = std::sync::Arc::new(
            rayon::ThreadPoolBuilder::new()
                .num_threads(4)
                .build()
                .expect("a built pool"),
        );
        let series: Vec<_> = (0..8)
            .map(|_| {
                let config = config.clone();
                let pool = std::sync::Arc::clone(&pool);
                std::thread::spawn(move || {
                    pool.install(|| {
                        load_bars_uncached(&config, "ticks", Timeframe::Minutes(1))
                            .expect("a loadable source")
                    })
                })
            })
            .map(|handle| handle.join().expect("a finished thread"))
            .collect();
        assert!(series.windows(2).all(|pair| pair[0] == pair[1]));
        assert_eq!(series[0].bars.len(), 120);
        std::fs::remove_dir_all(&dir).expect("a removable scratch directory");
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
        assert_eq!(bars.bars, ticks);
        assert_eq!(bars.skipped, 0);
    }

    #[test]
    fn a_chained_load_matches_the_direct_one() {
        let config = config();
        let direct = load_bars_uncached(&config, "demo", Timeframe::Minutes(5)).unwrap();
        let chained = load_bars(&config, "demo", Timeframe::Minutes(5)).unwrap();
        assert_eq!(chained, direct);
        assert_ne!(direct.bars.len(), 0);
    }

    #[test]
    fn a_file_source_writes_one_tick_entry_for_every_timeframe() {
        use std::fmt::Write as _;

        let dir = std::env::temp_dir().join(format!("tickdata-bars-ticks-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("a creatable scratch directory");
        let path = dir.join("ticks.csv");
        let mut csv = String::from("timestamp,price,symbol\n");
        for minute in 0..10 {
            writeln!(csv, "2024-01-01T00:0{minute}:00Z,{},ES", 100 + minute)
                .expect("writing to a String never fails");
        }
        std::fs::write(&path, csv).expect("a written file");
        let config = Config::parse(&format!(
            "[sources.ticks]\nkind = \"files\"\npath = \"{}\"\n",
            path.display()
        ))
        .expect("a valid config");
        let source = &config.sources["ticks"];
        let inputs = feed::inputs(source).expect("one listed file");
        let digest = cache::source_digest_with("ticks", source, Some(&inputs)).expect("a digest");
        assert!(
            cache::try_load_ticks(&digest).is_none(),
            "nothing parsed this series yet"
        );

        let first = load_bars(&config, "ticks", Timeframe::Minutes(1)).expect("a loadable source");
        assert_eq!(first.bars.len(), 10);
        let mapped = cache::try_load_ticks(&digest).expect("the tick entry the load writes");
        assert_eq!(mapped.slice().len(), 10);
        assert_eq!(
            mapped.slice().price(0).expect("a valid price").as_f64(),
            100.0
        );

        // A second timeframe reuses that series instead of reading the file
        // again, and answers exactly what a direct aggregation does.
        let chained =
            load_bars(&config, "ticks", Timeframe::Minutes(5)).expect("a loadable source");
        let direct =
            load_bars_uncached(&config, "ticks", Timeframe::Minutes(5)).expect("a loadable source");
        assert_eq!(chained, direct);
        assert_eq!(chained.bars.len(), 2);
        std::fs::remove_dir_all(&dir).expect("a removable scratch directory");
    }

    #[test]
    fn a_bar_memo_entry_is_replaced_when_the_file_changes() {
        use std::fmt::Write as _;

        let dir = std::env::temp_dir().join(format!("tickdata-bars-memo-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("a creatable scratch directory");
        let path = dir.join("ticks.csv");
        let config = Config::parse(&format!(
            "[sources.ticks]\nkind = \"files\"\npath = \"{}\"\n",
            path.display()
        ))
        .expect("a valid config");
        let write_rows = |rows: &[(&str, i64)]| {
            let mut csv = String::from("timestamp,price,symbol\n");
            for (minute, price) in rows {
                writeln!(csv, "2024-01-01T00:{minute}:00Z,{price},ES")
                    .expect("writing to a String never fails");
            }
            std::fs::write(&path, csv).expect("a written file");
        };

        write_rows(&[("00", 100), ("01", 101)]);
        let first =
            load_bars_uncached(&config, "ticks", Timeframe::Minutes(1)).expect("a loadable source");
        let again =
            load_bars_uncached(&config, "ticks", Timeframe::Minutes(1)).expect("a loadable source");
        assert_eq!(first, again);
        assert_eq!(first.bars.len(), 2);

        write_rows(&[("00", 100), ("01", 101), ("02", 102)]);
        let changed =
            load_bars_uncached(&config, "ticks", Timeframe::Minutes(1)).expect("a loadable source");
        assert_eq!(
            changed.bars.len(),
            3,
            "an edited file must not serve stale bars"
        );
        assert_eq!(changed.bars[2].close.as_f64(), 102.0);
        std::fs::remove_dir_all(&dir).expect("a removable scratch directory");
    }

    #[test]
    fn the_extent_is_the_first_open_and_the_last_close() {
        let config = config();
        let series = load_bars(&config, "demo", Timeframe::Minutes(1)).unwrap();
        let bars = &series.bars;
        assert_eq!(
            bars_extent(&config, "demo", Timeframe::Minutes(1)),
            Some((bars[0].ts_open, bars[bars.len() - 1].ts_close))
        );
    }
}
