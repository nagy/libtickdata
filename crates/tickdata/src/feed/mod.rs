//! File-backed tick sources: a path or a glob of tick files, read once and
//! served in time order.
//!
//! One kind, `files`, because the format is a property of the file and not of
//! the feed: a `*.csv` and a `*.parquet` dumped by the same vendor merge into one
//! series, and a user who switches a dump format does not rewrite their config.
//!
//! ```toml
//! [sources.es]
//! kind = "files"
//! paths = ["/data/ES-2024-*.csv", "/data/ES-trades.parquet"]
//! symbol = "ES"
//! ```
//!
//! | Key | Meaning |
//! |---|---|
//! | `path` | one path or glob pattern |
//! | `paths` | array of paths or glob patterns |
//! | `symbol` | instrument for a file that has no symbol column; a file that carries one must agree |
//! | `timestamp_unit` | unit of a bare integer timestamp: `s`, `ms`, `us`, `ns` (default `ns`) |
//!
//! A price must be positive and a symbol non-empty without whitespace; a row
//! that breaks a rule is skipped and counted.  A tick carries the instant and
//! the price, nothing else: a `size` and a `side` column are read and dropped,
//! and bar volume is zero.
//!
//! A row that cannot be read is skipped and counted, never fatal: a vendor file
//! with three broken lines is still a file worth loading.  A file that cannot be
//! read or yields no tick is skipped with a warning when another file in the set
//! produces ticks; a set with no usable file fails naming one of the files, and a
//! symbol disagreement is always fatal.  The usability check opens only the
//! header or footer each read, so the warning repeats even on a warm cache.
//!
//! The read is [`TickColumns`]: two `i64` columns and one price scale for the
//! whole series, so a file's rows never become a `Vec<Tick>`.  Files parse in
//! parallel — CSV chunks and Parquet row groups decode across the pool — each
//! is sorted on its own, and the merge folds them by `(timestamp, file index)`
//! straight into the series' columns — the order a single stable sort over the
//! concatenation produced.  Files whose sorted ranges are disjoint concatenate
//! directly; overlapping files merge by cursors or a min-heap.  Every file's
//! columns exist until the merge starts, so the peak is their sum plus the
//! merged series: 16 bytes per tick twice, against a `Vec<Tick>` (48 bytes and a
//! symbol per row) twice before.
//!
//! Parquet takes two extra fast paths: a simple required-column schema decodes
//! straight into `(i64, i64)` columns when footer statistics prove a constant
//! symbol (configured, or inferred when the option is absent), and direct bar
//! loads aggregate clean, sorted, disjoint Parquet row groups straight into bars
//! without building the tick series at all.  Both
//! fall back to the general path whenever their proofs do not hold, so values,
//! warnings, skipped counts, and errors stay identical.  Bar loads run with
//! tick caching off and write only their own bar entry; explicit tick loads
//! still keep the tick cache.
//!
//! The file read hands the shared tick-series loader ([`crate::series_load`]) its
//! expanded file list, freshness check, and parser; the loader answers from the
//! store's tick entry (see [`crate::cache`]) or the process' session memo (see
//! [`crate::session`]) when the series was parsed before, and otherwise runs the
//! parse under one leader gate.

mod csv_file;
mod parquet_file;

use std::{
    cmp::Reverse,
    collections::{BinaryHeap, HashSet},
    fs::File,
    path::{Path, PathBuf},
    sync::{Arc, Once},
};

use common_nix_store::{Digest, Fingerprint};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use rayon::prelude::*;
use rust_decimal::Decimal;
use tracing::warn;

use crate::{
    TickSource,
    bar::OhlcvBar,
    cache,
    config::SourceConfig,
    option,
    series_load::{self, SeriesIdentity},
    session::Series,
    source::SourceError,
    tick::{Symbol, Tick, Timestamp},
    tick_column::{TickColumns, TickSlice},
    timeframe::Timeframe,
};

/// Kind name used in a `kind = "..."` config entry.
pub const KIND: &str = "files";

const KNOWN_OPTIONS: &[&str] = &["path", "paths", "symbol", "timestamp_unit"];

/// Column names accepted for the instant a tick printed.
pub(super) const TIMESTAMP_COLUMNS: &[&str] = &["timestamp", "time", "ts", "datetime", "date"];

/// Column names accepted for the price.
pub(super) const PRICE_COLUMNS: &[&str] = &["price", "px", "last"];

/// Column names accepted for the instrument.
pub(super) const SYMBOL_COLUMNS: &[&str] = &["symbol", "instrument", "ticker"];

/// A file set read once, served in time order.
#[derive(Debug)]
pub struct FileSource {
    name: String,
    /// The parsed series: its own columns, or the mapping they live in.
    series: Arc<Series>,
    index: usize,
}

impl FileSource {
    /// Read every file the config names and hold the merged series.
    ///
    /// # Errors
    ///
    /// [`SourceError::InvalidOption`] for an option the kind cannot use,
    /// [`SourceError::SymbolMismatch`] when a file carries a second instrument,
    /// and [`SourceError::File`] when no file in the set is usable.
    pub fn from_config(name: &str, config: &SourceConfig) -> Result<Self, SourceError> {
        let options = FileOptions::from_config(config)?;
        let files = usable_inputs(config, &options)?;
        Self::with_files(name, config, &options, &files, None, false)
    }

    /// Read the file set the caller already expanded.
    ///
    /// The cache key and the read must name the same files, so the loader takes
    /// the list instead of expanding the globs a second time.  `digest` is that
    /// key, when the caller computed one: it names the tick entry in the store,
    /// and `write_ticks` says whether a fresh parse should write that entry.
    pub(crate) fn from_inputs(
        name: &str,
        config: &SourceConfig,
        files: &[PathBuf],
        digest: Option<&Digest>,
        write_ticks: bool,
    ) -> Result<Self, SourceError> {
        let options = FileOptions::from_config(config)?;
        Self::with_files(name, config, &options, files, digest, write_ticks)
    }

    /// Give up the source's series handle.
    pub(crate) fn into_series(self) -> Arc<Series> {
        self.series
    }

    /// Wrap the series `files` produce.
    fn with_files(
        name: &str,
        config: &SourceConfig,
        options: &FileOptions<'_>,
        files: &[PathBuf],
        digest: Option<&Digest>,
        write_ticks: bool,
    ) -> Result<Self, SourceError> {
        if files.is_empty() {
            return Err(SourceError::invalid_option(
                "path",
                "no file matched, so there is no tick to read",
            ));
        }
        Ok(Self {
            name: name.to_owned(),
            series: read(name, config, options, files, digest, write_ticks)?,
            index: 0,
        })
    }
}

impl TickSource for FileSource {
    fn name(&self) -> &str {
        &self.name
    }

    fn skipped(&self) -> u64 {
        self.series.skipped()
    }

    fn columns(&self) -> Option<TickSlice<'_>> {
        Some(self.series.slice())
    }
}

impl Iterator for FileSource {
    type Item = Result<Tick, SourceError>;

    fn next(&mut self) -> Option<Self::Item> {
        let slice = self.series.slice();
        // A row the columns cannot turn into a `Tick` (a corrupt entry's
        // mantissa, an instant outside the calendar) is skipped, not treated as
        // the end of the stream: the rows after it are still there.
        while self.index < slice.len() {
            let tick = slice.tick(self.index);
            self.index += 1;
            if let Some(tick) = tick {
                return Some(Ok(tick));
            }
        }
        None
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        // Rows are skipped without being counted here, so the exact length is
        // only an upper bound.
        (0, Some(self.series.slice().len() - self.index))
    }
}

/// The series `files` produce through the shared tick-series loader, with file
/// stamps deciding whether a parsed snapshot is still current.
fn read(
    name: &str,
    config: &SourceConfig,
    options: &FileOptions<'_>,
    files: &[PathBuf],
    digest: Option<&Digest>,
    write_ticks: bool,
) -> Result<Arc<Series>, SourceError> {
    let identity = SeriesIdentity::for_file(name, config, files, digest);
    series_load::load(
        &identity,
        digest,
        write_ticks,
        |stamps| snapshot_matches(name, config, files, digest, stamps),
        || read_sources(files, options),
    )
}

/// Whether the files on disk still name the snapshot the caller asked for.
fn snapshot_matches(
    name: &str,
    config: &SourceConfig,
    files: &[PathBuf],
    digest: Option<&Digest>,
    stamps: &[Fingerprint],
) -> bool {
    digest.map_or_else(
        || cache::stamps(files) == stamps,
        |expected| cache::source_digest_with(name, config, Some(files)) == Some(*expected),
    )
}

/// The files this config reads, filtered to the ones the header/footer probe
/// accepts.
///
/// The cache keys a source on the bytes its files hold, and it needs that key
/// before deciding whether to read them at all, so expansion and the cheap
/// usability probe stand alone.  A rejected file is warned on every call, so a
/// warm cache hit still reports the source it ignores.
///
/// # Errors
///
/// [`SourceError::InvalidOption`] when no path is configured or a pattern is
/// invalid, [`SourceError::SymbolMismatch`] when a file disagrees with its
/// configured symbol, and the first file error when no file is usable.
pub(crate) fn inputs(config: &SourceConfig) -> Result<Vec<PathBuf>, SourceError> {
    let options = FileOptions::from_config(config)?;
    usable_inputs(config, &options)
}

/// The configured `path`/`paths` patterns, in read order.
fn input_patterns(config: &SourceConfig) -> Result<Vec<String>, SourceError> {
    let mut patterns = option::strings(config, "paths")?;
    if let Some(single) = option::string(config, "path")? {
        patterns.insert(0, single.to_owned());
    }
    if patterns.is_empty() {
        return Err(SourceError::invalid_option(
            "path",
            "one of `path` or `paths` is required",
        ));
    }
    Ok(patterns)
}

/// Expand, probe, and drop unusable files for one read.
fn usable_inputs(
    config: &SourceConfig,
    options: &FileOptions<'_>,
) -> Result<Vec<PathBuf>, SourceError> {
    let files = expand(&input_patterns(config)?)?;
    filter_inputs(files, options)
}

/// Keep the files whose cheap probe succeeds, warning for each dropped one.
///
/// A configuration error or symbol mismatch is fatal; a file-level failure is
/// dropped so the remaining files still answer the load.  When every file drops,
/// the first file error is returned, never an empty series.
fn filter_inputs(
    files: Vec<PathBuf>,
    options: &FileOptions<'_>,
) -> Result<Vec<PathBuf>, SourceError> {
    let mut kept = Vec::with_capacity(files.len());
    let mut first_error: Option<SourceError> = None;
    for path in files {
        match probe(&path, options) {
            Ok(()) => kept.push(path),
            Err(error) => match error {
                SourceError::File { .. } => {
                    warn!("skipping price source: {error}");
                    if first_error.is_none() {
                        first_error = Some(error);
                    }
                }
                other
                @ (SourceError::InvalidOption { .. } | SourceError::SymbolMismatch { .. }) => {
                    return Err(other);
                }
            },
        }
    }
    if kept.is_empty() {
        return Err(first_error.unwrap_or_else(|| {
            SourceError::invalid_option("path", "no file matched, so there is no tick to read")
        }));
    }
    Ok(kept)
}

/// Check a file's header or footer without parsing its rows.
fn probe(path: &Path, options: &FileOptions<'_>) -> Result<(), SourceError> {
    if is_parquet(path) {
        parquet_file::probe(path, options)
    } else {
        csv_file::probe(path, options)
    }
}

/// What one file contributed.
#[derive(Debug)]
pub(super) struct Loaded {
    /// The file's ticks, as `(nanoseconds, price)` rows in file order.
    pub(super) rows: Vec<(i64, Decimal)>,
    /// The one instrument the file names, when it says.
    pub(super) symbol: Option<Symbol>,
    pub(super) skipped: u64,
}

/// One parsed row, or why it is not a tick.
pub(super) enum RowProblem {
    /// The row is unreadable: count it and go on.
    Skip(String),
    /// The row names another instrument, which fails the file.
    OtherSymbol(String),
}

/// Fold the instrument a row names into the file's one symbol.
pub(super) fn fold_row_symbol(symbol: &mut Option<Symbol>, text: &str) -> Result<(), RowProblem> {
    if let Some(known) = symbol.as_ref()
        && known.as_str() == text
    {
        return Ok(());
    }
    if text.is_empty() {
        return Err(RowProblem::Skip("symbol is empty".to_owned()));
    }
    if text.chars().any(char::is_whitespace) {
        return Err(RowProblem::Skip(format!(
            "symbol must not contain whitespace, got {text:?}"
        )));
    }
    match symbol {
        Some(known) if known.as_str() != text => Err(RowProblem::OtherSymbol(text.to_owned())),
        Some(_) => Ok(()),
        None => match Symbol::new(text) {
            Ok(found) => {
                *symbol = Some(found);
                Ok(())
            }
            Err(error) => Err(RowProblem::Skip(error.to_string())),
        },
    }
}

/// The error a file whose rows name two instruments fails with.
pub(super) fn symbol_mismatch(path: &Path, expected: Option<&Symbol>, found: &str) -> SourceError {
    SourceError::symbol_mismatch(path.display(), expected.map_or("", Symbol::as_str), found)
}

/// The options a file read needs.
pub(super) struct FileOptions<'a> {
    /// Instrument for rows that carry none; rows that carry one must agree.
    pub(super) symbol: Option<&'a str>,
    /// Unit of a bare integer timestamp.
    pub(super) timestamp_unit: TimestampUnit,
    /// Whether the config named the unit, rather than taking the default.
    pub(super) timestamp_unit_explicit: bool,
}

impl<'a> FileOptions<'a> {
    /// Read the kind's option table.
    fn from_config(config: &'a SourceConfig) -> Result<Self, SourceError> {
        option::reject_unknown(config, KNOWN_OPTIONS)?;
        let (timestamp_unit, timestamp_unit_explicit) =
            match option::string(config, "timestamp_unit")? {
                None => (TimestampUnit::Nanosecond, false),
                Some(text) => (
                    TimestampUnit::parse(text).ok_or_else(|| {
                        SourceError::invalid_option(
                            "timestamp_unit",
                            "expected `s`, `ms`, `us` or `ns`",
                        )
                    })?,
                    true,
                ),
            };
        Ok(Self {
            symbol: option::string(config, "symbol")?,
            timestamp_unit,
            timestamp_unit_explicit,
        })
    }
}

/// The unit a bare integer timestamp counts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TimestampUnit {
    Second,
    Millisecond,
    Microsecond,
    Nanosecond,
}

impl TimestampUnit {
    /// Read a unit name.
    pub(super) fn parse(text: &str) -> Option<Self> {
        match text.trim().to_ascii_lowercase().as_str() {
            "s" | "sec" | "secs" | "second" | "seconds" => Some(Self::Second),
            "ms" | "msec" | "millisecond" | "milliseconds" => Some(Self::Millisecond),
            "us" | "usec" | "microsecond" | "microseconds" => Some(Self::Microsecond),
            "ns" | "nsec" | "nanosecond" | "nanoseconds" => Some(Self::Nanosecond),
            _ => None,
        }
    }

    /// The count as nanoseconds since the Unix epoch.
    const fn to_nanos(self, count: i128) -> Option<i128> {
        let factor = match self {
            Self::Second => 1_000_000_000,
            Self::Millisecond => 1_000_000,
            Self::Microsecond => 1_000,
            Self::Nanosecond => 1,
        };
        count.checked_mul(factor)
    }
}

/// An instant written as RFC 3339, or as a count in `unit`.
pub(super) fn timestamp(text: &str, unit: TimestampUnit, explicit: bool) -> Option<Timestamp> {
    let text = text.trim();
    if let Ok(instant) = text.parse::<Timestamp>() {
        return Some(instant);
    }
    let count: i128 = text.parse().ok()?;
    warn_small_timestamp(count, unit, explicit);
    Timestamp::from_nanosecond(unit.to_nanos(count)?).ok()
}

/// Warn once when a bare integer timestamp is small enough to be a coarser unit.
///
/// The nanosecond default is what existing dumps use, but a millisecond file
/// that omits `timestamp_unit` would otherwise land in 1970 without a word.
/// One warning per process is enough to point at the option.
pub(super) fn warn_small_timestamp(count: i128, unit: TimestampUnit, explicit: bool) {
    static WARNED: Once = Once::new();
    if explicit || unit != TimestampUnit::Nanosecond {
        return;
    }
    if count.unsigned_abs() >= 100_000_000_000_000_000 {
        return;
    }
    WARNED.call_once(|| {
        warn!(
            "bare integer timestamps are read as nanoseconds by default; set `timestamp_unit` if \
             this file counts seconds, milliseconds or microseconds"
        );
    });
}

/// A path or a glob pattern, expanded into the files it names.
///
/// A pattern with glob metacharacters is expanded and its matches sorted; a
/// literal path that is not a readable file is warned and skipped.  Duplicates
/// across patterns are dropped, keeping first-seen order.
fn expand(patterns: &[String]) -> Result<Vec<PathBuf>, SourceError> {
    let mut files = Vec::new();
    let mut seen = HashSet::new();
    let mut first_error: Option<SourceError> = None;
    for pattern in patterns {
        if pattern.is_empty() {
            continue;
        }
        let matches = if has_glob_meta(pattern) {
            let mut paths = Vec::new();
            for result in glob::glob(pattern)
                .map_err(|error| SourceError::invalid_option("path", error.to_string()))?
            {
                paths.push(
                    result
                        .map_err(|error| SourceError::invalid_option("path", error.to_string()))?,
                );
            }
            if paths.is_empty() {
                warn!("path pattern '{pattern}' matched no files");
            }
            paths.sort();
            paths
        } else {
            let path = PathBuf::from(pattern);
            if !path.is_file() {
                let error = SourceError::invalid_option(
                    "path",
                    format!("{pattern} is not a readable file"),
                );
                warn!("skipping price source: {error}");
                if first_error.is_none() {
                    first_error = Some(error);
                }
                continue;
            }
            vec![path]
        };
        for path in matches {
            if seen.insert(path.clone()) {
                files.push(path);
            }
        }
    }
    if files.is_empty() {
        return Err(first_error.unwrap_or_else(|| {
            SourceError::invalid_option("path", "no file matched, so there is no tick to read")
        }));
    }
    Ok(files)
}

/// Whether a pattern holds a glob metacharacter.
fn has_glob_meta(pattern: &str) -> bool {
    pattern.contains(['*', '?', '['])
}

/// The error a file that produced no tick is skipped with.
pub(super) fn no_tick_error(path: &Path, skipped: u64) -> SourceError {
    SourceError::file(
        path.display(),
        format!(
            "no tick in the file ({skipped} row(s) skipped); expected tick columns \
             price,timestamp and optionally symbol"
        ),
    )
}

/// Read one file, dispatching on its extension.
fn load(path: &Path, options: &FileOptions<'_>) -> Result<Loaded, SourceError> {
    let loaded = if is_parquet(path) {
        parquet_file::load(path, options)?
    } else {
        csv_file::load(path, options)?
    };
    if loaded.rows.is_empty() {
        return Err(no_tick_error(path, loaded.skipped));
    }
    if loaded.skipped > 0 {
        warn!(
            "{}: {} malformed row(s) skipped",
            path.display(),
            loaded.skipped
        );
    }
    Ok(loaded)
}

/// Whether the file is a Parquet file, by its extension.
fn is_parquet(path: &Path) -> bool {
    path.extension()
        .and_then(|extension| extension.to_str())
        .is_some_and(|extension| extension.eq_ignore_ascii_case("parquet"))
}

/// Aggregate Parquet file sets straight from row groups into bars when the
/// files are simple, sorted, and carry one symbol proven constant by footer
/// statistics, configured or inferred when the option is absent.
///
/// `None` means the caller should use the general tick-series and aggregation
/// path.
pub(crate) fn try_load_bars(
    config: &SourceConfig,
    files: &[PathBuf],
    timeframe: Timeframe,
) -> Result<Option<(Vec<OhlcvBar>, u64)>, SourceError> {
    let options = FileOptions::from_config(config)?;
    if let Some(text) = options.symbol {
        Symbol::new(text.to_owned())
            .map_err(|error| SourceError::invalid_option("symbol", error.to_string()))?;
    }
    if !files.iter().all(|path| is_parquet(path)) {
        return Ok(None);
    }
    match parquet_file::try_load_bars(files, &options, timeframe) {
        Ok(bars) => Ok(bars),
        Err(SourceError::File { .. }) => Ok(None),
        Err(error) => Err(error),
    }
}

/// Parse every source and merge the files into one ordered series.
///
/// Files parse in parallel; the merge is ordered by `(timestamp, file index)`,
/// which is exactly what a single stable sort over the concatenation produced —
/// equal-timestamp ticks keep file order, and rows inside a file keep their own.
fn read_sources(
    files: &[PathBuf],
    options: &FileOptions<'_>,
) -> Result<(TickColumns, u64), SourceError> {
    let parsed: Vec<Result<(TickColumns, u64), SourceError>> = files
        .par_iter()
        .map(|path| load_source(path, options))
        .collect();
    let mut columns = Vec::with_capacity(parsed.len());
    let mut paths = Vec::with_capacity(parsed.len());
    let mut symbol: Option<Symbol> = None;
    let mut skipped = 0u64;
    let mut first_error: Option<SourceError> = None;
    for (path, file) in files.iter().zip(parsed) {
        let (file_columns, file_skipped) = match file {
            Ok(file) => file,
            Err(error) => match error {
                SourceError::File { .. } => {
                    warn!("skipping price source: {error}");
                    if first_error.is_none() {
                        first_error = Some(error);
                    }
                    continue;
                }
                other
                @ (SourceError::InvalidOption { .. } | SourceError::SymbolMismatch { .. }) => {
                    return Err(other);
                }
            },
        };
        // Each file already enforced a single symbol for its own rows, so this
        // is the cross-file rule.
        if let Some(found) = file_columns.symbol() {
            ensure_symbol(&mut symbol, found, path)?;
        }
        skipped += file_skipped;
        paths.push(path.clone());
        columns.push(file_columns);
    }
    if columns.is_empty() {
        return Err(first_error.unwrap_or_else(|| {
            SourceError::invalid_option("path", "no file matched, so there is no tick to read")
        }));
    }
    let (timestamps, mantissas, price_scale) = merge_sources(&paths, columns)?;
    Ok((
        TickColumns::from_parts(timestamps, mantissas, price_scale, symbol),
        skipped,
    ))
}

/// Parse one source file into its own columns.
///
/// A file that produced rows but not one tick is not tick data, and saying so
/// here names the file: the per-row errors alone read like a corrupt tick file.
fn load_source(path: &Path, options: &FileOptions<'_>) -> Result<(TickColumns, u64), SourceError> {
    if is_parquet(path)
        && let Some(loaded) = parquet_file::try_load_columns(path, options)?
    {
        let columns = TickColumns::from_parts(
            loaded.timestamps,
            loaded.mantissas,
            loaded.scale,
            loaded.symbol,
        );
        return Ok((columns, 0));
    }
    let Loaded {
        rows,
        symbol,
        skipped,
    } = load(path, options)?;
    let columns = TickColumns::from_rows(rows, symbol)
        .map_err(|error| SourceError::file(path.display(), error.to_string()))?;
    Ok((columns, skipped))
}

/// Widen every file to one scale, sort it, and merge the files in order.
///
/// One scale per series is what makes a price comparable as an `i64`; widening
/// multiplies a mantissa by a power of ten, which is exact, and a value that
/// would not fit is refused rather than rounded.
fn merge_sources(
    paths: &[PathBuf],
    mut files: Vec<TickColumns>,
) -> Result<(Vec<i64>, Vec<i64>, u32), SourceError> {
    let price_scale = files
        .iter()
        .map(TickColumns::price_scale)
        .max()
        .unwrap_or(0);
    let failures: Vec<Option<SourceError>> = files
        .par_iter_mut()
        .zip(paths.par_iter())
        .map(|(file, path)| {
            if !file.rescale_to(price_scale) {
                return Some(SourceError::file(
                    path.display(),
                    format!(
                        "a price in this file does not fit an i64 at the series scale \
                         {price_scale}, which another file's price sets"
                    ),
                ));
            }
            file.sort_by_timestamp();
            None
        })
        .collect();
    if let Some(error) = failures.into_iter().flatten().next() {
        return Err(error);
    }

    if files.len() == 1 {
        let only = files.pop().expect("one file");
        let (timestamps, mantissas, scale) = only.into_parts();
        return Ok((timestamps, mantissas, scale));
    }

    let total: usize = files.iter().map(TickColumns::len).sum();
    if files_are_disjoint(&files) {
        let (timestamps, mantissas) = merge_disjoint(&files, total);
        return Ok((timestamps, mantissas, price_scale));
    }
    let slices: Vec<TickSlice<'_>> = files.iter().map(TickColumns::as_slice).collect();
    // For a handful of files a cursor scan beats the heap's pop/push per tick;
    // many files still use the heap so the merge stays O(n log k).
    let (timestamps, mantissas) = if slices.len() <= 8 {
        merge_cursors(&slices, total)
    } else {
        merge_heap(&slices, total)
    };
    Ok((timestamps, mantissas, price_scale))
}

/// Whether the sorted files' timestamp ranges do not overlap in file order.
fn files_are_disjoint(files: &[TickColumns]) -> bool {
    let mut previous_last: Option<i64> = None;
    for file in files {
        let slice = file.as_slice();
        let (Some(first), Some(last)) = (slice.timestamps().first(), slice.timestamps().last())
        else {
            continue;
        };
        if previous_last.is_some_and(|previous| *first < previous) {
            return false;
        }
        previous_last = Some(*last);
    }
    true
}

/// Concatenate disjoint files in parallel.
fn merge_disjoint(files: &[TickColumns], total: usize) -> (Vec<i64>, Vec<i64>) {
    let mut timestamps = vec![0i64; total];
    let mut mantissas = vec![0i64; total];
    let mut ts_parts = Vec::with_capacity(files.len());
    let mut m_parts = Vec::with_capacity(files.len());
    let mut ts_rest = timestamps.as_mut_slice();
    let mut m_rest = mantissas.as_mut_slice();
    for file in files {
        let len = file.len();
        let (ts_head, ts_tail) = ts_rest.split_at_mut(len);
        let (m_head, m_tail) = m_rest.split_at_mut(len);
        ts_parts.push(ts_head);
        m_parts.push(m_head);
        ts_rest = ts_tail;
        m_rest = m_tail;
    }
    ts_parts
        .par_iter_mut()
        .zip(m_parts.par_iter_mut())
        .zip(files.par_iter())
        .for_each(|((ts_dst, m_dst), file)| {
            let slice = file.as_slice();
            copy_columns(ts_dst, m_dst, slice.timestamps(), slice.mantissas());
        });
    (timestamps, mantissas)
}

/// Merge overlapping files by scanning each file's cursor for the next tick.
fn merge_cursors(slices: &[TickSlice<'_>], total: usize) -> (Vec<i64>, Vec<i64>) {
    let mut timestamps = Vec::with_capacity(total);
    let mut mantissas = Vec::with_capacity(total);
    let mut cursors = vec![0usize; slices.len()];
    for _ in 0..total {
        let mut best: Option<(i64, usize)> = None;
        for (index, slice) in slices.iter().enumerate() {
            let cursor = cursors[index];
            if let Some(ts) = slice.timestamps().get(cursor)
                && best.is_none_or(|(best_ts, _)| *ts < best_ts)
            {
                best = Some((*ts, index));
            }
        }
        let Some((ts, index)) = best else {
            break;
        };
        let cursor = cursors[index];
        timestamps.push(ts);
        mantissas.push(slices[index].mantissa(cursor));
        cursors[index] += 1;
    }
    (timestamps, mantissas)
}

/// Merge many overlapping files through a min-heap.
fn merge_heap(slices: &[TickSlice<'_>], total: usize) -> (Vec<i64>, Vec<i64>) {
    let mut timestamps = Vec::with_capacity(total);
    let mut mantissas = Vec::with_capacity(total);
    // One cursor per file, ordered by the next instant and then by file index.
    let mut heap: BinaryHeap<Reverse<(i64, usize)>> = BinaryHeap::with_capacity(slices.len());
    let mut cursors = vec![0usize; slices.len()];
    for (index, slice) in slices.iter().enumerate() {
        if let Some(ts) = slice.timestamps().first() {
            heap.push(Reverse((*ts, index)));
        }
    }
    while let Some(Reverse((ts, index))) = heap.pop() {
        let slice = slices[index];
        timestamps.push(ts);
        mantissas.push(slice.mantissa(cursors[index]));
        cursors[index] += 1;
        if let Some(next) = slice.timestamps().get(cursors[index]) {
            heap.push(Reverse((*next, index)));
        }
    }
    (timestamps, mantissas)
}

/// Smallest column slice worth another rayon split while copying.
const PAR_COPY_MIN: usize = 1 << 18;

/// Copy one file's columns into its slot in the merged result.
fn copy_columns(ts_dst: &mut [i64], m_dst: &mut [i64], ts_src: &[i64], m_src: &[i64]) {
    if ts_src.len() <= PAR_COPY_MIN {
        ts_dst.copy_from_slice(ts_src);
        m_dst.copy_from_slice(m_src);
        return;
    }
    let mid = ts_src.len() / 2;
    let (ts_dst_l, ts_dst_r) = ts_dst.split_at_mut(mid);
    let (m_dst_l, m_dst_r) = m_dst.split_at_mut(mid);
    let (ts_src_l, ts_src_r) = ts_src.split_at(mid);
    let (m_src_l, m_src_r) = m_src.split_at(mid);
    rayon::join(
        || copy_columns(ts_dst_l, m_dst_l, ts_src_l, m_src_l),
        || copy_columns(ts_dst_r, m_dst_r, ts_src_r, m_src_r),
    );
}

/// Check a file's instrument against the series', and take it when it is the
/// first one named.
fn ensure_symbol(
    expected: &mut Option<Symbol>,
    found: &Symbol,
    path: &Path,
) -> Result<(), SourceError> {
    match expected {
        Some(known) if known != found => Err(symbol_mismatch(path, Some(known), found.as_str())),
        Some(_) => Ok(()),
        None => {
            *expected = Some(found.clone());
            Ok(())
        }
    }
}

/// How many rows a file holds, without reading them into memory.
///
/// A Parquet file answers from its footer; a CSV file counts its records, which
/// still parses the file but holds none of it.  The count is rows, not ticks: a
/// row the loader would skip is counted too, and nothing here parses a column
/// name.  For a status line or a progress bar, not for a read; `ticks` and
/// `bars` report how many rows they actually skipped.
///
/// # Errors
///
/// [`SourceError::File`] when the file cannot be opened or has no readable
/// footer.
pub fn count_rows(path: &Path) -> Result<u64, SourceError> {
    let count = if is_parquet(path) {
        let file = File::open(path)
            .map_err(|error| SourceError::file(path.display(), error.to_string()))?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(file)
            .map_err(|error| SourceError::file(path.display(), error.to_string()))?;
        u64::try_from(builder.metadata().file_metadata().num_rows()).unwrap_or(0)
    } else {
        let mut reader = csv::Reader::from_path(path)
            .map_err(|error| SourceError::file(path.display(), error.to_string()))?;
        u64::try_from(reader.records().count()).unwrap_or(u64::MAX)
    };
    Ok(count)
}

#[cfg(test)]
mod tests {
    use std::{fs::File, io::Write as _, sync::Arc};

    use arrow_array::{
        BinaryArray, Decimal128Array, Float64Array, RecordBatch, StringArray,
        TimestampMillisecondArray, TimestampNanosecondArray,
    };
    use arrow_schema::{DataType, Field, Schema, TimeUnit};
    use parquet::{
        arrow::ArrowWriter,
        file::properties::{EnabledStatistics, WriterProperties},
    };

    use super::*;
    use crate::Config;

    /// A directory that removes itself, so the tests never share a path.
    struct Scratch(PathBuf);

    impl Scratch {
        fn new(name: &str) -> Self {
            let path =
                std::env::temp_dir().join(format!("tickdata-feed-{}-{name}", std::process::id()));
            std::fs::create_dir_all(&path).expect("a creatable scratch directory");
            Self(path)
        }

        fn write(&self, name: &str, text: &str) -> PathBuf {
            let path = self.0.join(name);
            let mut file = File::create(&path).expect("a writable file");
            file.write_all(text.as_bytes()).expect("a written file");
            path
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    /// The ticks a config table's file source produces.
    fn read(text: &str) -> Result<Vec<Tick>, crate::ConfigError> {
        let config = Config::parse(text).expect("a parseable config");
        let source = config.build_source("ticks")?;
        Ok(source.collect::<Result<Vec<_>, _>>()?)
    }

    #[test]
    fn files_merge_into_one_sorted_series() {
        // The later timestamp sits in the first file, so only the merge and the
        // sort can put the series in order.
        let scratch = Scratch::new("merge");
        scratch.write(
            "b.csv",
            "timestamp,price,symbol\n2024-01-01T00:02:00Z,102,ES\n",
        );
        scratch.write(
            "a.csv",
            "timestamp,price,symbol\n2024-01-01T00:00:00Z,100,ES\n2024-01-01T00:01:00Z,101,ES\n",
        );
        let ticks = read(&format!(
            "[sources.ticks]\nkind = \"files\"\npaths = [\"{0}/b.csv\", \"{0}/a.csv\"]\n",
            scratch.0.display()
        ))
        .expect("a readable file set");
        assert_eq!(ticks.len(), 3);
        assert!(
            ticks
                .windows(2)
                .all(|pair| pair[0].timestamp <= pair[1].timestamp)
        );
        assert_eq!(ticks[2].price.as_f64(), 102.0);
    }

    #[test]
    fn each_file_sorts_before_the_merge() {
        let scratch = Scratch::new("sort-before-merge");
        scratch.write(
            "a.csv",
            "timestamp,price\n2024-01-01T00:02:00Z,102\n2024-01-01T00:00:00Z,100\n",
        );
        scratch.write("b.csv", "timestamp,price\n2024-01-01T00:01:00Z,101\n");
        let ticks = read(&format!(
            "[sources.ticks]\nkind = \"files\"\npaths = [\"{0}/a.csv\", \"{0}/b.csv\"]\nsymbol = \
             \"ES\"\n",
            scratch.0.display()
        ))
        .expect("a readable file set");
        assert_eq!(
            ticks
                .iter()
                .map(|tick| tick.price.as_f64())
                .collect::<Vec<_>>(),
            vec![100.0, 101.0, 102.0]
        );
    }

    #[test]
    fn equal_instants_keep_file_order() {
        // The intra-bucket open and close of the bars built from this series
        // follow the merge order, so the file order has to be the tie-break.
        let scratch = Scratch::new("ties");
        scratch.write("a.csv", "timestamp,price\n2024-01-01T00:00:00Z,100\n");
        scratch.write("b.csv", "timestamp,price\n2024-01-01T00:00:00Z,101\n");
        let ticks = read(&format!(
            "[sources.ticks]\nkind = \"files\"\npaths = [\"{0}/a.csv\", \"{0}/b.csv\"]\nsymbol = \
             \"ES\"\n",
            scratch.0.display()
        ))
        .expect("a readable file set");
        assert_eq!(
            ticks
                .iter()
                .map(|tick| tick.price.as_f64())
                .collect::<Vec<_>>(),
            vec![100.0, 101.0]
        );
    }

    #[test]
    fn a_glob_names_every_file_it_matches() {
        let scratch = Scratch::new("glob");
        scratch.write("es-1.csv", "timestamp,price\n1704067200000000000,100\n");
        scratch.write("es-2.csv", "timestamp,price\n1704067260000000000,101\n");
        let ticks = read(&format!(
            "[sources.ticks]\nkind = \"files\"\npath = \"{}/es-*.csv\"\nsymbol = \"ES\"\n",
            scratch.0.display()
        ))
        .expect("a readable file set");
        assert_eq!(ticks.len(), 2);
        assert!(ticks.iter().all(|tick| tick.symbol.as_str() == "ES"));
        assert_eq!(ticks[0].timestamp.as_second(), 1_704_067_200);
    }

    #[test]
    fn a_timestamp_unit_option_overrides_the_nanosecond_default() {
        let scratch = Scratch::new("timestamp-unit");
        scratch.write("es.csv", "timestamp,price\n1704067200000,100\n");
        let ticks = read(&format!(
            "[sources.ticks]\nkind = \"files\"\npath = \"{}/es.csv\"\nsymbol = \
             \"ES\"\ntimestamp_unit = \"ms\"\n",
            scratch.0.display()
        ))
        .expect("a readable file");
        assert_eq!(ticks[0].timestamp.as_second(), 1_704_067_200);
    }

    #[test]
    fn two_instruments_in_one_source_are_an_error() {
        let scratch = Scratch::new("symbols");
        scratch.write(
            "a.csv",
            "timestamp,price,symbol\n2024-01-01T00:00:00Z,100,ES\n",
        );
        scratch.write(
            "b.csv",
            "timestamp,price,symbol\n2024-01-01T00:01:00Z,100,NQ\n",
        );
        let error = read(&format!(
            "[sources.ticks]\nkind = \"files\"\npaths = [\"{0}/a.csv\", \"{0}/b.csv\"]\n",
            scratch.0.display()
        ))
        .expect_err("two instruments are not one series");
        assert!(error.to_string().contains("does not match"), "{error}");
    }

    #[test]
    fn a_file_with_no_tick_row_is_an_error() {
        // A truncated dump or a stray empty file is not a source with no data;
        // the file the user has to look at has to be named.
        let scratch = Scratch::new("empty");
        scratch.write("empty.csv", "timestamp,price,symbol\n");
        let error = read(&format!(
            "[sources.ticks]\nkind = \"files\"\npath = \"{}/empty.csv\"\n",
            scratch.0.display()
        ))
        .expect_err("a file with no tick row is not a source");
        assert!(error.to_string().contains("no tick in the file"), "{error}");
    }

    #[test]
    fn an_empty_file_is_skipped_when_another_file_loads() {
        let scratch = Scratch::new("empty-sibling");
        let empty = scratch.write("empty.csv", "timestamp,price,symbol\n");
        let good = scratch.write(
            "good.csv",
            "timestamp,price,symbol\n2024-01-01T00:00:00Z,100,ES\n",
        );
        let config = Config::parse(&format!(
            "[sources.ticks]\nkind = \"files\"\npaths = [\"{}\", \"{}\"]\n",
            empty.display(),
            good.display()
        ))
        .expect("a parseable config");
        let ticks = crate::load_ticks_uncached(&config, "ticks").expect("a usable sibling loads");
        assert_eq!(ticks.len(), 1);
        assert_eq!(ticks.slice().symbol().map(Symbol::as_str), Some("ES"));
        assert_eq!(
            inputs(&config.sources["ticks"]).expect("one usable input"),
            vec![good]
        );
    }

    #[test]
    fn a_wrong_schema_file_is_skipped_when_another_file_loads() {
        let scratch = Scratch::new("schema-sibling");
        let bad = scratch.write("bad.csv", "foo,bar\n1,2\n");
        let good = scratch.write(
            "good.csv",
            "timestamp,price,symbol\n2024-01-01T00:00:00Z,100,ES\n",
        );
        let config = Config::parse(&format!(
            "[sources.ticks]\nkind = \"files\"\npaths = [\"{}\", \"{}\"]\n",
            bad.display(),
            good.display()
        ))
        .expect("a parseable config");
        let ticks = crate::load_ticks_uncached(&config, "ticks").expect("a usable sibling loads");
        assert_eq!(ticks.len(), 1);
    }

    #[test]
    fn a_corrupt_parquet_file_is_skipped_when_another_file_loads() {
        let scratch = Scratch::new("corrupt-parquet");
        let bad = scratch.0.join("bad.parquet");
        std::fs::write(&bad, b"not a parquet file").expect("a written file");
        let good = scratch.0.join("good.parquet");
        write_parquet_columns(&good, &[("ES", 100_000, 0)], None);
        let config = Config::parse(&format!(
            "[sources.ticks]\nkind = \"files\"\npaths = [\"{}\", \"{}\"]\nsymbol = \"ES\"\n",
            bad.display(),
            good.display()
        ))
        .expect("a parseable config");
        let bars = crate::load_bars_uncached(&config, "ticks", Timeframe::Minutes(1))
            .expect("a usable sibling loads");
        assert_eq!(bars.bars.len(), 1);
        assert_eq!(bars.bars[0].symbol.as_str(), "ES");
    }

    #[test]
    fn a_missing_literal_path_is_skipped_when_another_file_loads() {
        let scratch = Scratch::new("missing-literal");
        let missing = scratch.0.join("missing.csv");
        let good = scratch.write(
            "good.csv",
            "timestamp,price,symbol\n2024-01-01T00:00:00Z,100,ES\n",
        );
        let error = read(&format!(
            "[sources.ticks]\nkind = \"files\"\npath = \"{}\"\n",
            missing.display()
        ))
        .expect_err("one missing path is not a source");
        assert!(error.to_string().contains("not a readable file"), "{error}");
        let ticks = read(&format!(
            "[sources.ticks]\nkind = \"files\"\npaths = [\"{}\", \"{}\"]\n",
            missing.display(),
            good.display()
        ))
        .expect("a usable sibling loads");
        assert_eq!(ticks.len(), 1);
    }

    #[test]
    fn an_empty_parquet_file_is_skipped_and_the_good_file_keeps_direct_bars() {
        let scratch = Scratch::new("empty-parquet");
        let good = scratch.0.join("good.parquet");
        let empty = scratch.0.join("empty.parquet");
        let rows = [("ES", 100_000i128, 0i64), ("ES", 101_000, 1_000_000_000)];
        write_parquet_columns(&good, &rows, None);
        write_empty_parquet(&empty);
        let config = Config::parse(&format!(
            "[sources.ticks]\nkind = \"files\"\npaths = [\"{}\", \"{}\"]\nsymbol = \"ES\"\n",
            good.display(),
            empty.display()
        ))
        .expect("a parseable config");
        let bars = crate::load_bars_uncached(&config, "ticks", Timeframe::Minutes(1))
            .expect("the usable file loads");
        assert_eq!(bars.bars.len(), 1);
        assert_eq!(bars.bars[0].tick_count, 2);
        let cached =
            crate::load_bars(&config, "ticks", Timeframe::Minutes(1)).expect("cached bars load");
        assert_eq!(cached.bars, bars.bars);
        let ticks =
            crate::load_ticks_uncached(&config, "ticks").expect("the usable file's ticks load");
        assert_eq!(ticks.len(), 2);
    }

    #[test]
    fn a_parquet_float_lands_on_the_tick_scale() {
        // A float that keeps its binary tail carries 28 digits, which the tick
        // scale is the one place to round.
        let scratch = Scratch::new("parquet-scale");
        let path = scratch.0.join("ticks.parquet");
        write_parquet(&path);
        let ticks = read(&format!(
            "[sources.ticks]\nkind = \"files\"\npath = \"{}\"\n",
            path.display()
        ))
        .expect("a readable parquet file");
        assert!(
            ticks
                .iter()
                .all(|tick| tick.price.value().scale() <= crate::TICK_SCALE_DP),
            "a float must cross at the tick scale: {ticks:?}"
        );
    }

    #[test]
    fn a_source_with_no_path_is_an_error() {
        let error =
            read("[sources.ticks]\nkind = \"files\"\n").expect_err("a file source needs a path");
        assert!(
            error.to_string().contains("one of `path` or `paths`"),
            "{error}"
        );
    }

    #[test]
    fn a_parquet_file_reads_every_row_group_in_order() {
        let scratch = Scratch::new("parquet-groups");
        let path = scratch.0.join("ticks.parquet");
        write_parquet_groups(
            &path,
            &[
                ("ES", 0, 100.0),
                ("ES", 1, -1.0),
                ("ES", 2, 102.0),
                ("ES", 3, 103.0),
                ("ES", 4, 104.0),
            ],
        );
        let config = Config::parse(&format!(
            "[sources.ticks]\nkind = \"files\"\npath = \"{}\"\n",
            path.display()
        ))
        .expect("a parseable config");
        let mut source = config
            .build_source("ticks")
            .expect("a readable parquet file");
        let ticks: Vec<Tick> = source
            .by_ref()
            .collect::<Result<_, _>>()
            .expect("every row reads");
        assert_eq!(source.skipped(), 1);
        assert_eq!(ticks.len(), 4);
        assert_eq!(
            ticks
                .iter()
                .map(|tick| tick.timestamp.as_millisecond())
                .collect::<Vec<_>>(),
            vec![0, 2, 3, 4]
        );
        assert_eq!(ticks[3].price.as_f64(), 104.0);
    }

    #[test]
    fn a_parquet_symbol_mismatch_across_row_groups_is_an_error() {
        let scratch = Scratch::new("parquet-symbol-groups");
        let path = scratch.0.join("ticks.parquet");
        write_parquet_groups(
            &path,
            &[
                ("ES", 0, 100.0),
                ("ES", 1, 101.0),
                ("NQ", 2, 102.0),
                ("ES", 3, 103.0),
            ],
        );
        let error = read(&format!(
            "[sources.ticks]\nkind = \"files\"\npath = \"{}\"\n",
            path.display()
        ))
        .expect_err("two instruments are not one series");
        assert!(
            error
                .to_string()
                .contains("symbol 'NQ' does not match 'ES'"),
            "{error}"
        );
    }

    #[test]
    fn a_rescale_failure_names_the_first_bad_file() {
        let scratch = Scratch::new("rescale-order");
        scratch.write(
            "a.csv",
            "timestamp,price\n2024-01-01T00:00:00Z,100000000000\n",
        );
        scratch.write(
            "b.csv",
            "timestamp,price\n2024-01-01T00:00:01Z,1.12345678\n",
        );
        scratch.write(
            "c.csv",
            "timestamp,price\n2024-01-01T00:00:02Z,200000000000\n",
        );
        let error = read(&format!(
            "[sources.ticks]\nkind = \"files\"\npaths = [\"{0}/a.csv\", \"{0}/b.csv\", \
             \"{0}/c.csv\"]\nsymbol = \"ES\"\n",
            scratch.0.display()
        ))
        .expect_err("prices overflow at the widest scale");
        assert!(error.to_string().contains("a.csv"), "{error}");
    }

    #[test]
    fn a_parquet_file_reads_the_same_columns() {
        let scratch = Scratch::new("parquet");
        let path = scratch.0.join("ticks.parquet");
        write_parquet(&path);
        let ticks = read(&format!(
            "[sources.ticks]\nkind = \"files\"\npath = \"{}\"\n",
            path.display()
        ))
        .expect("a readable parquet file");
        assert_eq!(ticks.len(), 2);
        assert_eq!(ticks[0].symbol.as_str(), "ES");
        // 100.1 has no exact binary form: a float that keeps its tail would
        // report 100.09999999… and a size that never fits a cache column.
        assert_eq!(ticks[0].price.value().normalize().to_string(), "100.1");
        assert_eq!(
            ticks[1].timestamp.as_millisecond(),
            ticks[0].timestamp.as_millisecond() + 60_000
        );
    }

    #[test]
    fn one_file_set_is_parsed_once_per_process() {
        // The session memo is what keeps a second timeframe from reading and
        // sorting the same files again; an edited file must replace its entry.
        let scratch = Scratch::new("session");
        let path = scratch.write("ticks.csv", "timestamp,price\n2024-01-01T00:00:00Z,100\n");
        let config = Config::parse(&format!(
            "[sources.ticks]\nkind = \"files\"\npath = \"{}\"\nsymbol = \"ES\"\n",
            path.display()
        ))
        .expect("a parseable config");
        let source = &config.sources["ticks"];

        let first = FileSource::from_config("ticks", source).expect("a readable file");
        let second = FileSource::from_config("ticks", source).expect("a readable file");
        assert!(
            std::sync::Arc::ptr_eq(&first.series, &second.series),
            "a second read of unchanged files must not parse them again"
        );

        scratch.write(
            "ticks.csv",
            "timestamp,price\n2024-01-01T00:00:00Z,101\n2024-01-01T00:01:00Z,102\n",
        );
        let third = FileSource::from_config("ticks", source).expect("a readable file");
        assert!(
            !std::sync::Arc::ptr_eq(&first.series, &third.series),
            "an edited file must not be served from the session memo"
        );
        assert_eq!(third.series.slice().len(), 2);

        // The replacement has to be the memoized series: keeping the first one
        // would miss on stamps forever and re-parse the files on every read.
        let fourth = FileSource::from_config("ticks", source).expect("a readable file");
        assert!(
            std::sync::Arc::ptr_eq(&third.series, &fourth.series),
            "the edited series must replace its entry"
        );
    }

    #[test]
    fn concurrent_reads_parse_the_file_set_once() {
        let scratch = Scratch::new("concurrent-session");
        let path = scratch.write(
            "ticks.csv",
            "timestamp,price\n2024-01-01T00:00:00Z,100\n2024-01-01T00:01:00Z,101\n",
        );
        let config = std::sync::Arc::new(
            Config::parse(&format!(
                "[sources.ticks]\nkind = \"files\"\npath = \"{}\"\nsymbol = \"ES\"\n",
                path.display()
            ))
            .expect("a parseable config"),
        );
        let pool = std::sync::Arc::new(
            rayon::ThreadPoolBuilder::new()
                .num_threads(2)
                .build()
                .expect("a built pool"),
        );
        let start = std::sync::Arc::new(std::sync::Barrier::new(8));
        let mut handles = Vec::with_capacity(8);
        for _ in 0..8 {
            let config = std::sync::Arc::clone(&config);
            let pool = std::sync::Arc::clone(&pool);
            let start = std::sync::Arc::clone(&start);
            handles.push(std::thread::spawn(move || {
                start.wait();
                pool.install(|| {
                    FileSource::from_config("ticks", &config.sources["ticks"])
                        .expect("a readable file")
                        .series
                })
            }));
        }
        let series: Vec<_> = handles
            .into_iter()
            .map(|handle| handle.join().expect("a finished reader"))
            .collect();
        assert!(
            series
                .windows(2)
                .all(|pair| std::sync::Arc::ptr_eq(&pair[0], &pair[1])),
            "waiters must reuse the leader's parsed series"
        );
        assert_eq!(series[0].slice().len(), 2);
    }

    #[test]
    fn a_parquet_file_fast_paths_columns_and_direct_bars() {
        let scratch = Scratch::new("parquet-fast");
        let path = scratch.0.join("ticks.parquet");
        let rows = [
            ("ES", 100_000i128, 0i64),
            ("ES", 101_000, 1_000_000_000),
            ("ES", 102_000, 900_000_000_000),
            ("ES", 103_000, 901_000_000_000),
            ("ES", 104_000, 1_800_000_000_000),
        ];
        write_parquet_columns(&path, &rows, Some(2));
        let config = Config::parse(&format!(
            "[sources.ticks]\nkind = \"files\"\npath = \"{}\"\nsymbol = \"ES\"\n",
            path.display()
        ))
        .expect("a parseable config");
        let ticks = crate::load_ticks_uncached(&config, "ticks").expect("a readable file");
        assert_eq!(ticks.len(), 5);
        assert_eq!(ticks.skipped(), 0);
        assert_eq!(ticks.slice().price_scale(), 3);
        assert_eq!(ticks.slice().mantissa(0), 100_000);
        assert_eq!(ticks.slice().mantissa(4), 104_000);
        assert_eq!(ticks.slice().symbol().map(Symbol::as_str), Some("ES"));

        let options = FileOptions::from_config(&config.sources["ticks"]).expect("valid options");
        let direct = parquet_file::try_load_bars(
            std::slice::from_ref(&path),
            &options,
            Timeframe::Minutes(15),
        )
        .expect("a readable file")
        .expect("the direct fast path applies");
        assert_eq!(direct.1, 0);
        assert_eq!(direct.0.len(), 3);
        assert_eq!(direct.0[0].tick_count, 2);
        assert_eq!(direct.0[1].tick_count, 2);
        assert_eq!(direct.0[2].tick_count, 1);

        let bars = crate::load_bars_uncached(&config, "ticks", Timeframe::Minutes(15))
            .expect("loadable bars");
        let expected = crate::aggregate_columns(ticks.slice(), Timeframe::Minutes(15))
            .expect("aggregatable ticks");
        assert_eq!(bars.bars, expected);
        assert_eq!(bars.bars, direct.0);
        assert_eq!(bars.skipped, 0);

        let inputs = inputs(&config.sources["ticks"]).expect("one listed file");
        let digest = cache::source_digest_with("ticks", &config.sources["ticks"], Some(&inputs))
            .expect("a digest");
        let cached =
            crate::load_bars(&config, "ticks", Timeframe::Minutes(15)).expect("loadable bars");
        assert_eq!(cached.bars, expected);
        assert_eq!(cached.skipped, 0);
        assert!(
            cache::try_load(&digest, Timeframe::Minutes(15)).is_some(),
            "the cached load writes the requested bar entry"
        );
        assert!(
            cache::try_load_ticks(&digest).is_none(),
            "the cached direct path must not write a tick entry"
        );
    }

    #[test]
    fn a_parquet_file_infers_a_constant_symbol_without_the_option() {
        let scratch = Scratch::new("parquet-infer-symbol");
        let path = scratch.0.join("ticks.parquet");
        let rows = [
            ("ES", 100_000i128, 0i64),
            ("ES", 101_000, 1_000_000_000),
            ("ES", 102_000, 2_000_000_000),
            ("ES", 103_000, 3_000_000_000),
        ];
        write_parquet_columns(&path, &rows, Some(2));
        let config = Config::parse(&format!(
            "[sources.ticks]\nkind = \"files\"\npath = \"{}\"\n",
            path.display()
        ))
        .expect("a parseable config");
        let ticks = crate::load_ticks_uncached(&config, "ticks").expect("a readable file");
        assert_eq!(ticks.len(), 4);
        assert_eq!(ticks.slice().symbol().map(Symbol::as_str), Some("ES"));
        let expected = crate::aggregate_columns(ticks.slice(), Timeframe::Minutes(1))
            .expect("aggregatable ticks");
        let bars = crate::load_bars_uncached(&config, "ticks", Timeframe::Minutes(1))
            .expect("loadable bars");
        assert_eq!(bars.bars, expected);
        assert_eq!(bars.bars[0].symbol.as_str(), "ES");
        let options = FileOptions::from_config(&config.sources["ticks"]).expect("valid options");
        let direct = parquet_file::try_load_bars(
            std::slice::from_ref(&path),
            &options,
            Timeframe::Minutes(1),
        )
        .expect("a readable file")
        .expect("the direct fast path infers the symbol");
        assert_eq!(direct.0, expected);
    }

    #[test]
    fn a_parquet_inferred_symbol_mismatch_falls_back_and_errors() {
        let scratch = Scratch::new("parquet-infer-mismatch");
        let a = scratch.0.join("a.parquet");
        let b = scratch.0.join("b.parquet");
        write_parquet_columns(&a, &[("ES", 100_000, 0)], None);
        write_parquet_columns(&b, &[("NQ", 101_000, 1_000_000_000)], None);
        let config = Config::parse(&format!(
            "[sources.ticks]\nkind = \"files\"\npaths = [\"{}\", \"{}\"]\n",
            a.display(),
            b.display()
        ))
        .expect("a parseable config");
        let error = crate::load_bars_uncached(&config, "ticks", Timeframe::Minutes(1))
            .expect_err("two instruments are not one series");
        assert!(error.to_string().contains("does not match"), "{error}");
        let options = FileOptions::from_config(&config.sources["ticks"]).expect("valid options");
        assert!(
            parquet_file::try_load_bars(&[a, b], &options, Timeframe::Minutes(1))
                .expect("readable files")
                .is_none(),
            "files with different inferred symbols must take the general path"
        );
    }

    #[test]
    fn a_parquet_fast_path_falls_back_for_invalid_and_unsorted_rows() {
        let scratch = Scratch::new("parquet-fast-fallback");
        let path = scratch.0.join("ticks.parquet");
        let rows = [
            ("ES", 100_000i128, 0i64),
            ("ES", -1, 1_000_000_000),
            ("ES", 102_000, 2_000_000_000),
            ("ES", 101_000, 1_500_000_000),
        ];
        write_parquet_columns(&path, &rows, Some(2));
        let config = Config::parse(&format!(
            "[sources.ticks]\nkind = \"files\"\npath = \"{}\"\nsymbol = \"ES\"\n",
            path.display()
        ))
        .expect("a parseable config");
        let options = FileOptions::from_config(&config.sources["ticks"]).expect("valid options");
        assert!(
            parquet_file::try_load_bars(
                std::slice::from_ref(&path),
                &options,
                Timeframe::Minutes(1),
            )
            .expect("a readable file")
            .is_none(),
            "the direct path must reject a skipped and unsorted file"
        );
        let bars = crate::load_bars_uncached(&config, "ticks", Timeframe::Minutes(1))
            .expect("loadable bars");
        assert_eq!(bars.skipped, 1);
        assert_eq!(bars.bars.len(), 1);
        assert_eq!(bars.bars[0].tick_count, 3);
        assert_eq!(bars.bars[0].open.as_f64(), 100.0);
        assert_eq!(bars.bars[0].close.as_f64(), 102.0);
    }

    #[test]
    fn a_parquet_symbol_mismatch_falls_back_and_is_an_error() {
        let scratch = Scratch::new("parquet-fast-symbol");
        let path = scratch.0.join("ticks.parquet");
        let rows = [
            ("ES", 100_000i128, 0i64),
            ("ES", 101_000, 1_000_000_000),
            ("NQ", 102_000, 2_000_000_000),
        ];
        write_parquet_columns(&path, &rows, None);
        let config = Config::parse(&format!(
            "[sources.ticks]\nkind = \"files\"\npath = \"{}\"\nsymbol = \"ES\"\n",
            path.display()
        ))
        .expect("a parseable config");
        let error = crate::load_bars_uncached(&config, "ticks", Timeframe::Minutes(1))
            .expect_err("two instruments are not one series");
        assert!(error.to_string().contains("does not match"), "{error}");
    }

    #[test]
    fn a_parquet_direct_path_merges_disjoint_files_and_falls_back_for_overlap() {
        let scratch = Scratch::new("parquet-fast-files");
        let a = scratch.0.join("a.parquet");
        let b = scratch.0.join("b.parquet");
        write_parquet_columns(
            &a,
            &[("ES", 100_000, 0), ("ES", 101_000, 1_000_000_000)],
            None,
        );
        write_parquet_columns(
            &b,
            &[
                ("ES", 102_000, 2_000_000_000),
                ("ES", 103_000, 3_000_000_000),
            ],
            None,
        );
        let config = Config::parse(&format!(
            "[sources.ticks]\nkind = \"files\"\npaths = [\"{}\", \"{}\"]\nsymbol = \"ES\"\n",
            a.display(),
            b.display()
        ))
        .expect("a parseable config");
        let options = FileOptions::from_config(&config.sources["ticks"]).expect("valid options");
        let files = [a, b.clone()];
        let direct = parquet_file::try_load_bars(&files, &options, Timeframe::Minutes(1))
            .expect("readable files")
            .expect("the direct path applies to disjoint files");
        assert_eq!(direct.0.len(), 1);
        assert_eq!(direct.0[0].tick_count, 4);

        write_parquet_columns(
            &b,
            &[("ES", 102_000, 500_000_000), ("ES", 103_000, 2_000_000_000)],
            None,
        );
        assert!(
            parquet_file::try_load_bars(&files, &options, Timeframe::Minutes(1))
                .expect("readable files")
                .is_none(),
            "the direct path must fall back when file ranges overlap"
        );
        let bars = crate::load_bars_uncached(&config, "ticks", Timeframe::Minutes(1))
            .expect("loadable bars");
        assert_eq!(bars.bars.len(), 1);
        assert_eq!(bars.bars[0].open.as_f64(), 100.0);
        assert_eq!(bars.bars[0].close.as_f64(), 103.0);
        assert_eq!(bars.bars[0].tick_count, 4);
    }

    #[test]
    fn a_parquet_binary_symbol_still_takes_the_general_path_and_errors() {
        let scratch = Scratch::new("parquet-fast-binary-symbol");
        let path = scratch.0.join("ticks.parquet");
        let schema = Arc::new(Schema::new(vec![
            Field::new("symbol", DataType::Binary, false),
            Field::new("price", DataType::Decimal128(18, 3), false),
            Field::new(
                "timestamp",
                DataType::Timestamp(TimeUnit::Nanosecond, None),
                false,
            ),
        ]));
        let symbols = BinaryArray::from(vec![Some(b"ES".as_slice()), Some(b"ES".as_slice())]);
        let prices = Decimal128Array::from(vec![100_000i128, 101_000])
            .with_precision_and_scale(18, 3)
            .expect("a representable decimal column");
        let times = TimestampNanosecondArray::from(vec![0i64, 1_000_000_000]);
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(symbols), Arc::new(prices), Arc::new(times)],
        )
        .expect("a record batch");
        let props = WriterProperties::builder()
            .set_statistics_enabled(EnabledStatistics::Chunk)
            .build();
        let file = File::create(&path).expect("a writable parquet file");
        let mut writer = ArrowWriter::try_new(file, schema, Some(props)).expect("a parquet writer");
        writer.write(&batch).expect("a written batch");
        writer.close().expect("a closed writer");
        let config = Config::parse(&format!(
            "[sources.ticks]\nkind = \"files\"\npath = \"{}\"\nsymbol = \"ES\"\n",
            path.display()
        ))
        .expect("a parseable config");
        let error = crate::load_bars_uncached(&config, "ticks", Timeframe::Minutes(1))
            .expect_err("a binary symbol column is not text");
        assert!(
            error
                .to_string()
                .contains("symbol column is Binary, not a string"),
            "{error}"
        );
    }

    #[test]
    fn a_row_count_reads_the_footer_not_the_rows() {
        let scratch = Scratch::new("count");
        let path = scratch.0.join("ticks.parquet");
        write_parquet(&path);
        assert_eq!(count_rows(&path).expect("a readable parquet file"), 2);

        let csv = scratch.write(
            "ticks.csv",
            "timestamp,price\n2024-01-01T00:00:00Z,100\n2024-01-01T00:01:00Z,101\n",
        );
        assert_eq!(count_rows(&csv).expect("a readable csv file"), 2);
    }

    /// A zero-row parquet file with the fast-path schema.
    fn write_empty_parquet(path: &Path) {
        let schema = Arc::new(Schema::new(vec![
            Field::new("symbol", DataType::Utf8, false),
            Field::new("price", DataType::Decimal128(18, 3), false),
            Field::new(
                "timestamp",
                DataType::Timestamp(TimeUnit::Nanosecond, None),
                false,
            ),
        ]));
        let file = File::create(path).expect("a writable parquet file");
        let writer = ArrowWriter::try_new(file, schema, None).expect("a parquet writer");
        writer.close().expect("a closed writer");
    }

    /// A tiny rule-of-three parquet file with decimal prices, nanosecond times,
    /// and chunk-level statistics for the fast paths.
    fn write_parquet_columns(path: &Path, rows: &[(&str, i128, i64)], max_rg: Option<usize>) {
        let schema = Arc::new(Schema::new(vec![
            Field::new("symbol", DataType::Utf8, false),
            Field::new("price", DataType::Decimal128(18, 3), false),
            Field::new(
                "timestamp",
                DataType::Timestamp(TimeUnit::Nanosecond, None),
                false,
            ),
        ]));
        let symbols =
            StringArray::from(rows.iter().map(|(symbol, ..)| *symbol).collect::<Vec<_>>());
        let prices =
            Decimal128Array::from(rows.iter().map(|(_, price, _)| *price).collect::<Vec<_>>())
                .with_precision_and_scale(18, 3)
                .expect("a representable decimal column");
        let times = TimestampNanosecondArray::from(
            rows.iter().map(|(_, _, time)| *time).collect::<Vec<_>>(),
        );
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(symbols), Arc::new(prices), Arc::new(times)],
        )
        .expect("a record batch");
        let mut props =
            WriterProperties::builder().set_statistics_enabled(EnabledStatistics::Chunk);
        if let Some(limit) = max_rg {
            props = props.set_max_row_group_row_count(Some(limit));
        }
        let file = File::create(path).expect("a writable parquet file");
        let mut writer =
            ArrowWriter::try_new(file, schema, Some(props.build())).expect("a parquet writer");
        writer.write(&batch).expect("a written batch");
        writer.close().expect("a closed writer");
    }

    /// A tiny parquet file whose writer cuts a row group every two rows.
    fn write_parquet_groups(path: &Path, rows: &[(&str, i64, f64)]) {
        let schema = Arc::new(Schema::new(vec![
            Field::new("symbol", DataType::Utf8, false),
            Field::new("price", DataType::Float64, false),
            Field::new(
                "timestamp",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
        ]));
        let symbols =
            StringArray::from(rows.iter().map(|(symbol, ..)| *symbol).collect::<Vec<_>>());
        let prices =
            Float64Array::from(rows.iter().map(|(_, _, price)| *price).collect::<Vec<_>>());
        let times = TimestampMillisecondArray::from(
            rows.iter().map(|(_, time, _)| *time).collect::<Vec<_>>(),
        );
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(symbols), Arc::new(prices), Arc::new(times)],
        )
        .expect("a record batch");
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(2))
            .build();
        let file = File::create(path).expect("a writable parquet file");
        let mut writer = ArrowWriter::try_new(file, schema, Some(props)).expect("a parquet writer");
        writer.write(&batch).expect("a written batch");
        writer.close().expect("a closed writer");
    }

    /// A two-row parquet file: symbol, price, size, side, millisecond time.
    ///
    /// The size and side columns are here on purpose: a file that carries them
    /// still reads, and they reach no tick.
    fn write_parquet(path: &Path) {
        let schema = Arc::new(Schema::new(vec![
            Field::new("symbol", DataType::Utf8, false),
            Field::new("price", DataType::Float64, false),
            Field::new("size", DataType::Float64, false),
            Field::new("side", DataType::Utf8, true),
            Field::new(
                "timestamp",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec!["ES", "ES"])),
                Arc::new(Float64Array::from(vec![100.1, 101.0])),
                Arc::new(Float64Array::from(vec![0.3, 2.0])),
                Arc::new(StringArray::from(vec![Some("buy"), None])),
                Arc::new(TimestampMillisecondArray::from(vec![0_i64, 60_000])),
            ],
        )
        .expect("a record batch");
        let file = File::create(path).expect("a writable parquet file");
        let mut writer = ArrowWriter::try_new(file, schema, None).expect("a parquet writer");
        writer.write(&batch).expect("a written batch");
        writer.close().expect("a closed writer");
    }
}
