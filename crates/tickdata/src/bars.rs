//! Loading a bar series: cache first, then a cached standard lower rung, then the ticks.
//!
//! The cache is transparent: a hit returns exactly the bars aggregation would
//! produce — including the count of input rows the read skipped — and every
//! failure on the cache side is a miss.  A write happens on the way past, so the
//! next process does not aggregate at all.
//!
//! A miss folds a cached lower rung from the standard ladder when one tiles the
//! target exactly (see [`chain_sub_timeframe`]); a cold load aggregates directly
//! and writes only the requested bar series.  Eligible Parquet file sets aggregate straight from row
//! groups into bars without building or caching a tick series; other sources
//! parse ticks, and a bar load never writes a tick cache entry.
//!
//! Within one process, bar series are memoized per source and timeframe beside
//! the tick series, validated by content digest or file stamps.  Concurrent
//! loads of one series coalesce around a leader that yields to rayon.

use std::{path::PathBuf, sync::Arc};

use common_nix_store::{Digest, Fingerprint};

use crate::{
    bar::{BarError, OhlcvBar, aggregate, aggregate_bars, aggregate_columns},
    cache,
    config::{Config, ConfigError, SourceConfig},
    feed, session, shared_load,
    source::{SourceError, TickSource},
    tick::Timestamp,
    tick_column::{TickColumns, TickSlice},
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

/// A loaded tick series: the source's ticks as columns.
///
/// The handle keeps the mapped or in-memory columns alive; [`Self::slice`]
/// borrows them without copying.
#[derive(Debug, Clone)]
pub struct TickSeries {
    series: Arc<session::Series>,
}

impl TickSeries {
    /// Wrap a loaded series.
    pub(crate) const fn new(series: Arc<session::Series>) -> Self {
        Self { series }
    }

    /// The series as a borrowed slice of columns.
    #[must_use]
    pub fn slice(&self) -> TickSlice<'_> {
        self.series.slice()
    }

    /// Input rows the source skipped as malformed.
    #[must_use]
    pub fn skipped(&self) -> u64 {
        self.series.skipped()
    }

    /// How many ticks the series holds.
    #[must_use]
    pub fn len(&self) -> usize {
        self.slice().len()
    }

    /// Whether the series holds no tick.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.slice().is_empty()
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

/// Load one configured source's tick series.
///
/// A cache hit maps the stored tick columns, a process memo hit borrows the
/// series it already parsed, and a cold read parses, merges, sorts and writes
/// the columns on the way past.  The returned handle keeps the columns alive.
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
/// use tickdata::{Config, load_ticks};
///
/// let config = Config::load()?;
/// let ticks = load_ticks(&config, "demo")?;
/// println!("{} ticks, {} rows skipped", ticks.len(), ticks.skipped());
/// # Ok(())
/// # }
/// ```
pub fn load_ticks(config: &Config, name: &str) -> Result<TickSeries, LoadError> {
    loop {
        let prepared = prepare(config, name)?;
        let series = load_ticks_prepared(config, name, &prepared)?;
        if prepared.is_current(name) {
            return Ok(series);
        }
    }
}

/// Load one configured source's tick series without reading or writing the
/// bar/tick cache.
///
/// Still uses the process' parsed-series memo, like [`load_bars_uncached`].
///
/// # Errors
///
/// The same failures as [`load_ticks`], minus any cache failure.
pub fn load_ticks_uncached(config: &Config, name: &str) -> Result<TickSeries, LoadError> {
    loop {
        let prepared = prepare_with_digest(config, name, false)?;
        let series = load_ticks_prepared(config, name, &prepared)?;
        if prepared.is_current(name) {
            return Ok(series);
        }
    }
}

/// Load a prepared source's tick columns.
fn load_ticks_prepared(
    config: &Config,
    name: &str,
    prepared: &Prepared<'_>,
) -> Result<TickSeries, LoadError> {
    let source_config = config
        .sources
        .get(name)
        .ok_or_else(|| ConfigError::UnknownSource {
            name: name.to_owned(),
        })?;
    if source_config.kind == feed::KIND {
        let source = match prepared.inputs.as_deref() {
            Some(files) => feed::FileSource::from_inputs(
                name,
                source_config,
                files,
                prepared.digest.as_ref(),
                true,
            )
            .map_err(|error| LoadError::Config(ConfigError::Source(error)))?,
            None => feed::FileSource::from_config(name, source_config)
                .map_err(|error| LoadError::Config(ConfigError::Source(error)))?,
        };
        return Ok(TickSeries::new(source.into_series()));
    }
    load_streaming_ticks(
        config,
        name,
        source_config,
        prepared.inputs.as_deref(),
        prepared.digest.as_ref(),
        true,
    )
}

/// Load tick columns from a kind that produces rows instead of holding a file
/// set, using the same tick entry, session memo and coalescing gate.
fn load_streaming_ticks(
    config: &Config,
    name: &str,
    source_config: &SourceConfig,
    inputs: Option<&[PathBuf]>,
    digest: Option<&Digest>,
    write_ticks: bool,
) -> Result<TickSeries, LoadError> {
    let identity = source_identity(name, source_config, inputs, digest);
    let key = identity.as_ref().map(|identity| identity.key.clone());
    let stamps = identity
        .as_ref()
        .map(SourceIdentity::stamps)
        .unwrap_or_default();
    if let Some(digest) = digest
        && let Some(mapped) = cache::try_load_ticks(digest)
    {
        let series = Arc::new(session::Series::mapped(mapped));
        if let Some(key) = key {
            session::put(key, stamps, Arc::clone(&series));
        }
        return Ok(TickSeries::new(series));
    }
    let (Some(key), Some(gate)) = (
        key,
        identity.as_ref().map(|identity| {
            let mut gate = Vec::with_capacity(identity.key.len() + 6);
            gate.extend_from_slice(b"ticks\0");
            gate.extend_from_slice(&identity.key);
            gate
        }),
    ) else {
        let (columns, skipped) = read_streaming_columns(config, name, inputs, digest, write_ticks)?;
        return Ok(TickSeries::new(Arc::new(session::Series::columns(
            columns, skipped,
        ))));
    };
    loop {
        if let Some(series) = session::get(&key, &stamps) {
            if write_ticks && let (Some(digest), Some(columns)) = (digest, series.own_columns()) {
                cache::store_ticks(digest, columns, series.skipped());
            }
            return Ok(TickSeries::new(series));
        }
        let Some(leader) = shared_load::take(gate.clone()) else {
            shared_load::wait_for_leader();
            continue;
        };
        // Another caller may have published while we waited for the gate.
        if let Some(series) = session::get(&key, &stamps) {
            if write_ticks && let (Some(digest), Some(columns)) = (digest, series.own_columns()) {
                cache::store_ticks(digest, columns, series.skipped());
            }
            drop(leader);
            return Ok(TickSeries::new(series));
        }
        match read_streaming_columns(config, name, inputs, digest, write_ticks) {
            Ok((columns, skipped)) => {
                let series = if write_ticks
                    && let Some(digest) = digest
                    && cache::store_ticks(digest, &columns, skipped)
                    && let Some(mapped) = cache::try_load_ticks(digest)
                {
                    Arc::new(session::Series::mapped(mapped))
                } else {
                    Arc::new(session::Series::columns(columns, skipped))
                };
                session::put(key, stamps, Arc::clone(&series));
                drop(leader);
                return Ok(TickSeries::new(series));
            }
            Err(error) => {
                drop(leader);
                return Err(error);
            }
        }
    }
}

/// Collect one streaming source's rows into columns.
fn read_streaming_columns(
    config: &Config,
    name: &str,
    inputs: Option<&[PathBuf]>,
    digest: Option<&Digest>,
    write_ticks: bool,
) -> Result<(TickColumns, u64), LoadError> {
    let mut source = config.build_source_with_inputs(name, inputs, digest, write_ticks)?;
    let columns = if let Some(columns) = source.columns() {
        TickColumns::from_parts(
            columns.timestamps().to_vec(),
            columns.mantissas().to_vec(),
            columns.price_scale(),
            columns.symbol().cloned(),
        )
    } else {
        let mut ticks = Vec::new();
        for tick in &mut *source {
            ticks.push(tick?);
        }
        TickColumns::from_ticks(ticks).map_err(crate::bar::BarError::Columns)?
    };
    let skipped = source.skipped();
    Ok((columns, skipped))
}

/// Load the bars of one configured source at `timeframe`.
///
/// A cache hit returns the stored series and the count of skipped rows it was
/// written with.  On a miss the series is aggregated from the largest cached
/// standard lower rung that tiles the timeframe, or directly from Parquet row
/// groups or ticks; only the requested bar entry is written back, never a tick
/// entry.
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
    loop {
        let prepared = prepare(config, name)?;
        let series = load_prepared(config, name, timeframe, &prepared)?;
        if prepared.is_current(name) {
            return Ok(series);
        }
    }
}

/// Load the bars as of `at`: every tick strictly before `at`, and nothing from
/// `at` on.
///
/// Completed buckets are kept unchanged; the bucket the cut lands inside is
/// rebuilt from the surviving ticks, so its OHLC is exact and no future tick
/// leaks into it.  A cut exactly at a bucket edge drops that bucket entirely.
/// The cut is a read-time view of the full series: no per-cut cache entry is
/// written, and repeated cuts reuse the process' full bar and tick memos.
///
/// # Errors
///
/// The same failures as [`load_bars`], including a source that cannot supply
/// the ticks needed to rebuild a straddling bucket.
///
/// # Examples
///
/// ```
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// use tickdata::{Config, Timeframe, Timestamp, load_bars_as_of};
///
/// let config = Config::parse(
///     r#"
///     [sources.demo]
///     kind = "demo"
///     symbol = "ES"
///     count = 120
///     interval_ms = 1000
///     start = "2024-01-01T00:00:00Z"
///     "#,
/// )?;
/// let cut: Timestamp = "2024-01-01T00:00:30Z".parse()?;
/// let series = load_bars_as_of(&config, "demo", Timeframe::Minutes(1), cut)?;
/// assert_eq!(series.bars.len(), 1);
/// assert_eq!(series.bars[0].tick_count, 30);
/// # Ok(())
/// # }
/// ```
pub fn load_bars_as_of(
    config: &Config,
    name: &str,
    timeframe: Timeframe,
    at: Timestamp,
) -> Result<BarSeries, LoadError> {
    loop {
        let prepared = prepare(config, name)?;
        let full = load_prepared(config, name, timeframe, &prepared)?;
        if !prepared.is_current(name) {
            continue;
        }
        let cut_ns = at.as_nanosecond();
        let kept = full
            .bars
            .partition_point(|bar| bar.ts_open.as_nanosecond() < cut_ns);
        let mut bars = full.bars[..kept].to_vec();
        let straddling_open = bars
            .last()
            .filter(|bar| bar.ts_close.as_nanosecond() > cut_ns)
            .map(|bar| bar.ts_open);
        if let Some(open) = straddling_open {
            let rebuilt = rebuild_straddling_bar(
                config,
                name,
                timeframe,
                prepared.inputs.as_deref(),
                prepared.digest.as_ref(),
                open,
                cut_ns,
            )?;
            match rebuilt {
                Some(bar) => {
                    if let Some(last) = bars.last_mut() {
                        *last = bar;
                    }
                }
                None => {
                    bars.pop();
                }
            }
        }
        if !prepared.is_current(name) {
            continue;
        }
        return Ok(BarSeries {
            bars,
            skipped: full.skipped,
        });
    }
}

/// Load the bars of one configured source, reading and writing no cache.
///
/// The direct path: the series is aggregated from ticks, never from a cached rung.
/// Useful for a one-off read, or on a machine where the cache is not wanted.
/// Clean, sorted, disjoint Parquet file sets aggregate row groups straight into
/// bars; everything else uses the general tick-series path.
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
    loop {
        let prepared = prepare_with_digest(config, name, false)?;
        let series = load_prepared(config, name, timeframe, &prepared)?;
        if prepared.is_current(name) {
            return Ok(series);
        }
    }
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
    if !cache::store_available() {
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

/// One source's inputs and cache key, expanded once for a full or as-of load.
struct Prepared<'a> {
    source: &'a SourceConfig,
    inputs: Option<Vec<PathBuf>>,
    digest: Option<Digest>,
    identity: Option<SourceIdentity>,
    stamps: Vec<Fingerprint>,
}

impl Prepared<'_> {
    /// Whether the files still describe the snapshot this load started from.
    fn is_current(&self, name: &str) -> bool {
        if self.source.kind != feed::KIND {
            return true;
        }
        let Some(files) = self.inputs.as_deref() else {
            return true;
        };
        self.digest.map_or_else(
            || cache::stamps(files) == self.stamps,
            |digest| cache::source_digest_with(name, self.source, Some(files)) == Some(digest),
        )
    }
}

/// Expand a file source's globs once and compute the identity the full and
/// as-of paths share.
fn prepare<'a>(config: &'a Config, name: &str) -> Result<Prepared<'a>, LoadError> {
    prepare_with_digest(config, name, cache::cache_enabled())
}

/// [`prepare`] with the cache explicitly on or off, so an uncached load still
/// gets the stable-stamp retry loop without computing a content digest.
fn prepare_with_digest<'a>(
    config: &'a Config,
    name: &str,
    cache_on: bool,
) -> Result<Prepared<'a>, LoadError> {
    let source = config
        .sources
        .get(name)
        .ok_or_else(|| ConfigError::UnknownSource {
            name: name.to_owned(),
        })?;
    // The digest and the read must name the same files.  An expansion failure
    // leaves no list, so the direct path reports it through `build_source`.
    let inputs: Option<Vec<PathBuf>> = if source.kind == feed::KIND {
        feed::inputs(source).ok()
    } else {
        None
    };
    let (digest, stamps) = if source.kind == feed::KIND {
        inputs.as_deref().map_or_else(
            || (None, Vec::new()),
            |files| loop {
                let before = cache::stamps(files);
                let digest = if cache_on {
                    cache::source_digest_with(name, source, Some(files))
                } else {
                    None
                };
                let after = cache::stamps(files);
                if before == after {
                    break (digest, before);
                }
            },
        )
    } else {
        let digest = if cache_on {
            cache::source_digest_with(name, source, None)
        } else {
            None
        };
        (digest, Vec::new())
    };
    let identity = source_identity(name, source, inputs.as_deref(), digest.as_ref());
    Ok(Prepared {
        source,
        inputs,
        digest,
        identity,
        stamps,
    })
}

/// Load a prepared source through the cache, or directly when it has no key.
fn load_prepared(
    config: &Config,
    name: &str,
    timeframe: Timeframe,
    prepared: &Prepared,
) -> Result<BarSeries, LoadError> {
    prepared.digest.as_ref().map_or_else(
        || {
            load_bars_direct(
                config,
                name,
                timeframe,
                prepared.inputs.as_deref(),
                prepared.identity.as_ref(),
            )
        },
        |digest| {
            load_bars_inner(
                config,
                name,
                timeframe,
                digest,
                prepared.inputs.as_deref(),
                prepared.identity.as_ref(),
            )
        },
    )
}

/// Rebuild the one bucket the cut lands inside from its surviving ticks.
///
/// A file source slices its mapped columns; any other source is iterated and
/// its ticks before the cut become columns.  `None` means not one tick of the
/// bucket printed before the cut, so the bar is dropped.
fn rebuild_straddling_bar(
    config: &Config,
    name: &str,
    timeframe: Timeframe,
    inputs: Option<&[PathBuf]>,
    digest: Option<&Digest>,
    open: Timestamp,
    cut_ns: i128,
) -> Result<Option<OhlcvBar>, LoadError> {
    let mut source = config.build_source_with_inputs(name, inputs, digest, false)?;
    if let Some(columns) = source.columns() {
        let open_ns = open.as_nanosecond();
        let end = columns
            .timestamps()
            .partition_point(|ts| i128::from(*ts) < cut_ns);
        let prefix = columns.prefix(end);
        let start = prefix
            .timestamps()
            .partition_point(|ts| i128::from(*ts) < open_ns);
        let bars = aggregate_columns(prefix.range(start, prefix.len()), timeframe)?;
        return Ok(bars.into_iter().find(|bar| bar.ts_open == open));
    }
    let open_ns = open.as_nanosecond();
    let mut ticks = Vec::new();
    for result in &mut *source {
        let tick = result?;
        if tick.timestamp.as_nanosecond() >= cut_ns {
            break;
        }
        if tick.timestamp.as_nanosecond() >= open_ns {
            ticks.push(tick);
        }
    }
    let columns = TickColumns::from_ticks(ticks).map_err(BarError::Columns)?;
    let bars = aggregate_columns(columns.as_slice(), timeframe)?;
    Ok(bars.into_iter().find(|bar| bar.ts_open == open))
}

/// The identity an in-process bar memo uses: content digest or, without one,
/// the source definition, expanded file list and file stamps.
#[derive(Debug)]
struct SourceIdentity {
    key: Vec<u8>,
    files: Option<Vec<PathBuf>>,
}

impl SourceIdentity {
    /// The current file stamps, so a waiter that woke after an edit uses the
    /// new snapshot instead of overwriting it with a stale stamp.
    fn stamps(&self) -> Vec<Fingerprint> {
        self.files.as_deref().map_or_else(Vec::new, cache::stamps)
    }
}

/// The memo identity of one source, when its inputs are known.
fn source_identity(
    name: &str,
    source: &SourceConfig,
    inputs: Option<&[PathBuf]>,
    digest: Option<&Digest>,
) -> Option<SourceIdentity> {
    if source.kind == feed::KIND {
        let files = inputs?;
        let mut key = Vec::with_capacity(39);
        if let Some(digest) = digest {
            key.extend_from_slice(b"digest\0");
            key.extend_from_slice(digest.as_bytes());
        } else {
            key.extend_from_slice(b"paths\0");
            key.extend_from_slice(cache::source_path_key(name, source, files).as_bytes());
        }
        Some(SourceIdentity {
            key,
            files: Some(files.to_vec()),
        })
    } else {
        let mut key = Vec::with_capacity(39);
        if let Some(digest) = digest {
            key.extend_from_slice(b"digest\0");
            key.extend_from_slice(digest.as_bytes());
        } else {
            let source_digest = cache::source_digest_with(name, source, None)?;
            key.extend_from_slice(b"source\0");
            key.extend_from_slice(source_digest.as_bytes());
        }
        Some(SourceIdentity { key, files: None })
    }
}

/// The gate key for one bar series, separate from any file-parse gate.
fn bar_gate(identity: &SourceIdentity, timeframe: Timeframe) -> Vec<u8> {
    let mut gate = Vec::with_capacity(identity.key.len() + 14);
    gate.extend_from_slice(b"bars\0");
    gate.extend_from_slice(&identity.key);
    gate.extend_from_slice(&timeframe.to_nanos().unwrap_or(0).to_le_bytes());
    gate.push(u8::from(matches!(timeframe, Timeframe::Weeks(_))));
    gate
}

/// Return the memoized bar series when it exists, otherwise let one caller
/// load it while the others yield to rayon and recheck.
fn memoized_bars(
    identity: Option<&SourceIdentity>,
    timeframe: Timeframe,
    mut load: impl FnMut() -> Result<BarSeries, LoadError>,
    current: impl Fn() -> bool,
) -> Result<BarSeries, LoadError> {
    let Some(identity) = identity else {
        return load();
    };
    loop {
        let stamps = identity.stamps();
        if let Some((bars, skipped)) = session::get_bars(&identity.key, &stamps, timeframe) {
            return Ok(BarSeries {
                bars: (*bars).clone(),
                skipped,
            });
        }
        let Some(leader) = shared_load::take(bar_gate(identity, timeframe)) else {
            shared_load::wait_for_leader();
            continue;
        };
        loop {
            let stamps = identity.stamps();
            if let Some((bars, skipped)) = session::get_bars(&identity.key, &stamps, timeframe) {
                drop(leader);
                return Ok(BarSeries {
                    bars: (*bars).clone(),
                    skipped,
                });
            }
            let result = load();
            if let Ok(series) = &result {
                if identity.stamps() != stamps || !current() {
                    continue;
                }
                session::put_bars(
                    identity.key.clone(),
                    stamps,
                    timeframe,
                    Arc::new(series.bars.clone()),
                    series.skipped,
                );
            }
            drop(leader);
            return result;
        }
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
    memoized_bars(
        identity,
        timeframe,
        || {
            let source_config =
                config
                    .sources
                    .get(name)
                    .ok_or_else(|| ConfigError::UnknownSource {
                        name: name.to_owned(),
                    })?;
            if source_config.kind == feed::KIND {
                if let Some(files) = inputs
                    && let Some((bars, skipped)) = direct_bars(source_config, files, timeframe)?
                {
                    return Ok(BarSeries { bars, skipped });
                }
                let mut source = config.build_source_with_inputs(name, inputs, None, false)?;
                let bars = aggregate_source(&mut source, timeframe)?;
                let skipped = source.skipped();
                return Ok(BarSeries { bars, skipped });
            }
            let series = load_streaming_ticks(config, name, source_config, inputs, None, false)?;
            let bars = aggregate_columns(series.slice(), timeframe)?;
            Ok(BarSeries {
                bars,
                skipped: series.skipped(),
            })
        },
        || true,
    )
}

/// [`load_bars`] with the digest already computed, and a read-only lookup of a
/// cached lower rung when one exists.
fn load_bars_inner(
    config: &Config,
    name: &str,
    timeframe: Timeframe,
    digest: &Digest,
    inputs: Option<&[PathBuf]>,
    identity: Option<&SourceIdentity>,
) -> Result<BarSeries, LoadError> {
    memoized_bars(
        identity,
        timeframe,
        || {
            if let Some((bars, skipped)) = cache::try_load(digest, timeframe) {
                return Ok(BarSeries { bars, skipped });
            }
            if cache::cache_enabled()
                && cache::store_available()
                && let Some(series) = load_cached_rung(config, name, timeframe, digest, inputs)?
            {
                return Ok(series);
            }
            let source_config =
                config
                    .sources
                    .get(name)
                    .ok_or_else(|| ConfigError::UnknownSource {
                        name: name.to_owned(),
                    })?;
            if source_config.kind == feed::KIND
                && let Some(files) = inputs
                && let Some((bars, skipped)) = direct_bars(source_config, files, timeframe)?
            {
                if digest_current(config, name, inputs, digest) {
                    cache::store_cached(digest, timeframe, &bars, skipped);
                }
                return Ok(BarSeries { bars, skipped });
            }
            let (bars, skipped) = if source_config.kind == feed::KIND {
                let mut source =
                    config.build_source_with_inputs(name, inputs, Some(digest), false)?;
                let bars = aggregate_source(&mut source, timeframe)?;
                (bars, source.skipped())
            } else {
                let series =
                    load_streaming_ticks(config, name, source_config, inputs, Some(digest), false)?;
                let bars = aggregate_columns(series.slice(), timeframe)?;
                (bars, series.skipped())
            };
            if digest_current(config, name, inputs, digest) {
                cache::store_cached(digest, timeframe, &bars, skipped);
            }
            Ok(BarSeries { bars, skipped })
        },
        || digest_current(config, name, inputs, digest),
    )
}

/// Aggregate an eligible Parquet file set directly, reporting a source setup
/// error the same way the general source path does.
fn direct_bars(
    source_config: &SourceConfig,
    files: &[PathBuf],
    timeframe: Timeframe,
) -> Result<Option<(Vec<OhlcvBar>, u64)>, LoadError> {
    feed::try_load_bars(source_config, files, timeframe)
        .map_err(|error| LoadError::Config(ConfigError::Source(error)))
}

/// Fold the largest cached standard lower rung that tiles `timeframe`, when one
/// exists.
///
/// A miss writes nothing: a cold load stores only the requested series rather
/// than pre-warming the whole divisibility chain.
fn load_cached_rung(
    config: &Config,
    name: &str,
    timeframe: Timeframe,
    digest: &Digest,
    inputs: Option<&[PathBuf]>,
) -> Result<Option<BarSeries>, LoadError> {
    let mut rung = chain_sub_timeframe(timeframe);
    while let Some(sub) = rung {
        if let Some((bars, skipped)) = cache::try_load(digest, sub) {
            let bars = aggregate_bars(bars, timeframe)?;
            if digest_current(config, name, inputs, digest) {
                cache::store_cached(digest, timeframe, &bars, skipped);
            }
            return Ok(Some(BarSeries { bars, skipped }));
        }
        rung = chain_sub_timeframe(sub);
    }
    Ok(None)
}

/// Whether the source still hashes to the digest a cache write would name.
fn digest_current(
    config: &Config,
    name: &str,
    inputs: Option<&[PathBuf]>,
    digest: &Digest,
) -> bool {
    let Some(source) = config.sources.get(name) else {
        return false;
    };
    if source.kind != feed::KIND {
        return true;
    }
    let Some(files) = inputs else {
        return false;
    };
    cache::source_digest_with(name, source, Some(files)) == Some(*digest)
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
        let start = std::sync::Arc::new(std::sync::Barrier::new(8));
        let mut handles = Vec::with_capacity(8);
        for _ in 0..8 {
            let config = config.clone();
            let pool = std::sync::Arc::clone(&pool);
            let start = std::sync::Arc::clone(&start);
            handles.push(std::thread::spawn(move || {
                start.wait();
                pool.install(|| {
                    load_bars_uncached(&config, "ticks", Timeframe::Minutes(1))
                        .expect("a loadable source")
                })
            }));
        }
        let series: Vec<_> = handles
            .into_iter()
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
    fn a_file_source_bar_load_writes_only_its_bars() {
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
        assert!(
            cache::try_load(&digest, Timeframe::Minutes(1)).is_some(),
            "the cold bar load writes its bar entry"
        );
        assert!(
            cache::try_load_ticks(&digest).is_none(),
            "a bar load must not write a tick entry"
        );

        let chained =
            load_bars(&config, "ticks", Timeframe::Minutes(5)).expect("a loadable source");
        let direct =
            load_bars_uncached(&config, "ticks", Timeframe::Minutes(5)).expect("a loadable source");
        assert_eq!(chained, direct);
        assert_eq!(chained.bars.len(), 2);
        assert!(cache::try_load(&digest, Timeframe::Minutes(5)).is_some());
        assert!(cache::try_load(&digest, Timeframe::Minutes(1)).is_some());
        assert!(cache::try_load_ticks(&digest).is_none());
        std::fs::remove_dir_all(&dir).expect("a removable scratch directory");
    }

    #[test]
    fn a_direct_path_option_error_is_a_config_error() {
        let dir =
            std::env::temp_dir().join(format!("tickdata-bars-bad-option-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("a creatable scratch directory");
        let path = dir.join("ticks.csv");
        std::fs::write(&path, "timestamp,price\n2024-01-01T00:00:00Z,100\n")
            .expect("a written file");
        let config = Config::parse(&format!(
            "[sources.ticks]\nkind = \"files\"\npath = \"{}\"\nbogus = 1\n",
            path.display()
        ))
        .expect("a valid tomlish config");
        for error in [
            load_bars(&config, "ticks", Timeframe::Minutes(1)).unwrap_err(),
            load_bars_uncached(&config, "ticks", Timeframe::Minutes(1)).unwrap_err(),
        ] {
            assert!(
                matches!(error, LoadError::Config(ConfigError::Source(_))),
                "{error:?}"
            );
        }
        std::fs::remove_dir_all(&dir).expect("a removable scratch directory");
    }

    #[test]
    fn a_cold_chained_load_stores_only_the_requested_series() {
        let config = Config::parse(
            r#"
            [sources.lazy]
            kind = "demo"
            symbol = "LAZY"
            count = 900
            interval_ms = 1000
            start = "2024-01-01T00:00:00Z"
            "#,
        )
        .expect("a valid config");
        let source = &config.sources["lazy"];
        let digest = cache::source_digest_with("lazy", source, None).expect("a digest");
        let bars = load_bars(&config, "lazy", Timeframe::Minutes(15)).expect("a loadable source");
        assert!(!bars.is_empty());
        assert!(cache::try_load(&digest, Timeframe::Minutes(15)).is_some());
        assert!(cache::try_load(&digest, Timeframe::Minutes(5)).is_none());
        assert!(cache::try_load(&digest, Timeframe::Minutes(1)).is_none());
        assert!(
            cache::try_load_ticks(&digest).is_none(),
            "a bar load must not write a tick entry"
        );

        let half_hour = load_bars(&config, "lazy", Timeframe::Minutes(30)).expect("loadable");
        let direct = load_bars_uncached(&config, "lazy", Timeframe::Minutes(30)).expect("loadable");
        assert_eq!(half_hour, direct);
        assert!(cache::try_load(&digest, Timeframe::Minutes(30)).is_some());
        assert!(cache::try_load(&digest, Timeframe::Minutes(5)).is_none());
        assert!(cache::try_load(&digest, Timeframe::Minutes(1)).is_none());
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
    fn as_of_matches_truncated_aggregation_at_every_cut() {
        use std::fmt::Write as _;

        const BASE: i64 = 1_704_067_200_000_000_000;
        const MINUTE: i64 = 60_000_000_000;
        let dir = std::env::temp_dir().join(format!("tickdata-bars-as-of-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("a creatable scratch directory");
        let path = dir.join("ticks.csv");
        let mut csv = String::from("timestamp,price,symbol\n");
        let mut rows = Vec::new();
        for bucket in 0..10i64 {
            for tick in 0..8i64 {
                let ts = BASE + bucket * MINUTE + tick * 6_000_000_000;
                let cents = 10_000 + bucket * 10 + tick * 3;
                writeln!(csv, "{ts},{}.{:02},ES", cents / 100, cents % 100)
                    .expect("writing to a String never fails");
                rows.push((ts, rust_decimal::Decimal::new(cents, 2)));
            }
        }
        writeln!(csv, "{},not-a-price,ES", BASE + 3 * MINUTE + 1_000_000_000)
            .expect("writing to a String never fails");
        std::fs::write(&path, csv).expect("a written file");
        let config = Config::parse(&format!(
            "[sources.ticks]\nkind = \"files\"\npath = \"{}\"\n",
            path.display()
        ))
        .expect("a valid config");
        let symbol = crate::Symbol::new("ES").expect("a valid symbol");
        let expected = |cut: i64, timeframe: Timeframe| {
            let kept: Vec<_> = rows
                .iter()
                .copied()
                .filter(|(ts, _)| i128::from(*ts) < i128::from(cut))
                .collect();
            let columns =
                TickColumns::from_rows(kept, Some(symbol.clone())).expect("representable prices");
            aggregate_columns(columns.as_slice(), timeframe).expect("aggregatable columns")
        };

        for timeframe in [
            Timeframe::Minutes(1),
            Timeframe::Minutes(5),
            Timeframe::Minutes(15),
        ] {
            for cut in [
                BASE,
                BASE + 30_000_000_000,
                BASE + MINUTE,
                BASE + MINUTE + 30_000_000_000,
                BASE + 5 * MINUTE,
                BASE + 5 * MINUTE + 30_000_000_000,
                BASE + 10 * MINUTE,
                BASE + 20 * MINUTE,
            ] {
                let at = Timestamp::from_nanosecond(i128::from(cut)).expect("a valid instant");
                let series =
                    load_bars_as_of(&config, "ticks", timeframe, at).expect("a loadable source");
                assert_eq!(
                    series.bars,
                    expected(cut, timeframe),
                    "{timeframe:?} at {cut}"
                );
                assert_eq!(series.skipped, 1, "the full read's skip count is kept");
            }
        }

        let full = load_bars(&config, "ticks", Timeframe::Minutes(1)).expect("a loadable source");
        assert_eq!(
            full.bars.len(),
            10,
            "an as-of read does not replace the full series"
        );
        std::fs::remove_dir_all(&dir).expect("a removable scratch directory");
    }

    #[test]
    fn cached_and_direct_bar_identities_differ_for_non_file_sources() {
        let config = config();
        let source = &config.sources["demo"];
        let digest = cache::source_digest_with("demo", source, None);
        let direct = source_identity("demo", source, None, None).expect("a demo identity");
        let cached =
            source_identity("demo", source, None, digest.as_ref()).expect("a demo identity");
        assert_ne!(
            direct.key, cached.key,
            "a direct load and a chained cached load must not share a memo entry"
        );
    }

    #[test]
    fn weekly_chain_and_as_of_keep_the_monday_anchor() {
        let config = Config::parse(
            r#"
            [sources.demo]
            kind = "demo"
            symbol = "ES"
            count = 800
            interval_ms = 3600000
            start = "2024-01-01T00:00:00Z"
            "#,
        )
        .expect("a valid config");
        let timeframe = Timeframe::Weeks(2);
        let full_cached = load_bars(&config, "demo", timeframe).expect("a loadable source");
        let full_direct =
            load_bars_uncached(&config, "demo", timeframe).expect("a loadable source");
        assert_eq!(full_cached, full_direct);

        // A week and seven days share a duration but not a bucket grid.
        let weeks = load_bars(&config, "demo", Timeframe::Weeks(1)).expect("a loadable source");
        let weeks_direct =
            load_bars_uncached(&config, "demo", Timeframe::Weeks(1)).expect("a loadable source");
        assert_eq!(weeks, weeks_direct);
        let days = load_bars(&config, "demo", Timeframe::Days(7)).expect("a loadable source");
        let days_direct =
            load_bars_uncached(&config, "demo", Timeframe::Days(7)).expect("a loadable source");
        assert_eq!(days, days_direct);
        assert_ne!(weeks.bars, days.bars);

        let cut: Timestamp = "2024-01-21T12:00:00Z".parse().expect("a valid instant");
        let mut source = config.build_source("demo").expect("a built source");
        let mut ticks = Vec::new();
        for result in &mut *source {
            let tick = result.expect("a valid tick");
            if tick.timestamp.as_nanosecond() >= cut.as_nanosecond() {
                break;
            }
            ticks.push(tick);
        }
        let columns = TickColumns::from_ticks(ticks).expect("rows fit");
        let expected =
            aggregate_columns(columns.as_slice(), timeframe).expect("aggregatable columns");
        let as_of = load_bars_as_of(&config, "demo", timeframe, cut).expect("a loadable source");
        assert_eq!(as_of.bars, expected);
    }

    #[test]
    fn load_ticks_returns_the_series_and_its_skip_count() {
        let dir = std::env::temp_dir().join(format!("tickdata-load-ticks-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("a creatable scratch directory");
        let path = dir.join("ticks.csv");
        let csv = "timestamp,price,symbol\n2024-01-01T00:00:00Z,100,ES\n2024-01-01T00:00:15Z,100,\
                   BAD SYMBOL\n2024-01-01T00:00:30Z,not-a-price,ES\n2024-01-01T00:01:00Z,101,ES\n";
        std::fs::write(&path, csv).expect("a written file");
        let config = Config::parse(&format!(
            "[sources.ticks]\nkind = \"files\"\npath = \"{}\"\n",
            path.display()
        ))
        .expect("a valid config");

        let cached = load_ticks(&config, "ticks").expect("loadable ticks");
        let direct = load_ticks_uncached(&config, "ticks").expect("loadable ticks");
        assert_eq!(cached.len(), 2);
        assert_eq!(cached.skipped(), 2);
        assert_eq!(cached.slice().timestamps(), direct.slice().timestamps());
        assert_eq!(cached.slice().mantissas(), direct.slice().mantissas());
        assert_eq!(cached.slice().price_scale(), direct.slice().price_scale());
        assert_eq!(direct.skipped(), 2);
        let bars = load_bars(&config, "ticks", Timeframe::Minutes(1)).expect("loadable bars");
        assert_eq!(bars.bars.len(), 2);
        assert_eq!(bars.skipped, 2);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn load_ticks_uses_the_cache_and_memo_for_a_streaming_source() {
        let config = config();
        let cached = load_ticks(&config, "demo").expect("loadable ticks");
        let source = &config.sources["demo"];
        let digest = cache::source_digest_with("demo", source, None).expect("a source digest");
        assert!(
            cache::try_load_ticks(&digest).is_some(),
            "load_ticks writes the streaming source's tick entry"
        );
        let identity = source_identity("demo", source, None, Some(&digest))
            .expect("a streaming source identity");
        assert!(
            session::get(&identity.key, &identity.stamps()).is_some(),
            "the streaming series lands in the process memo"
        );
        let again = load_ticks(&config, "demo").expect("memoized ticks");
        assert_eq!(again.skipped(), cached.skipped());
        let direct = load_ticks_uncached(&config, "demo").expect("loadable ticks");
        assert_eq!(cached.len(), direct.len());
        assert_eq!(cached.slice().timestamps(), direct.slice().timestamps());
        assert_eq!(cached.slice().mantissas(), direct.slice().mantissas());
        assert_eq!(cached.slice().price_scale(), direct.slice().price_scale());
        let bars = load_bars(&config, "demo", Timeframe::Minutes(1)).expect("loadable bars");
        let summed: u64 = bars.bars.iter().map(|bar| bar.tick_count).sum();
        assert_eq!(
            cached.len(),
            usize::try_from(summed).expect("tick count fits usize")
        );
        let uncached_bars =
            load_bars_uncached(&config, "demo", Timeframe::Minutes(1)).expect("uncached bars");
        assert_eq!(uncached_bars, bars);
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
