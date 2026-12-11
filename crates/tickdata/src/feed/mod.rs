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
//! A price must be positive, a size non-negative, and a symbol non-empty
//! without whitespace; a row that breaks a rule is skipped and counted. A side
//! reads `buy`/`sell` or `Bid`/`Ask` and writes back as `buy`/`sell`.
//!
//! A row that cannot be read is skipped and counted, never fatal: a vendor file
//! with three broken lines is still a file worth loading. A file that yields no
//! tick at all is an error, because it names the file the user has to look at.
//!
//! Ticks from every file are merged and sorted by timestamp, so overlapping or
//! out-of-order files still produce correct bars, and one series holds one
//! instrument.

mod csv_file;
mod parquet_file;

use std::{
    collections::HashSet,
    path::{Path, PathBuf},
    sync::Once,
};

use rayon::prelude::*;
use tracing::warn;

use crate::{
    TickSource,
    config::SourceConfig,
    option,
    source::SourceError,
    tick::{Symbol, Tick, Timestamp},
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

/// Column names accepted for the traded quantity.
pub(super) const SIZE_COLUMNS: &[&str] = &["size", "quantity", "qty", "volume"];

/// Column names accepted for the side.
pub(super) const SIDE_COLUMNS: &[&str] = &["side", "aggressor"];

/// Ticks a file set needs before the sort runs on the pool.
const PAR_SORT_MIN_TICKS: usize = 1 << 16;

/// A file set read once, served in time order.
#[derive(Debug)]
pub struct FileSource {
    name: String,
    ticks: Vec<Tick>,
    index: usize,
    skipped: u64,
}

impl FileSource {
    /// Read every file the config names and hold the merged series.
    ///
    /// # Errors
    ///
    /// [`SourceError::InvalidOption`] for an option the kind cannot use, and
    /// [`SourceError::File`] when a file cannot be read, holds no tick, or
    /// carries a second instrument.
    pub fn from_config(name: &str, config: &SourceConfig) -> Result<Self, SourceError> {
        let options = FileOptions::from_config(config)?;
        let files = inputs(config)?;
        Self::read(name, &options, &files)
    }

    /// Read the file set the caller already expanded.
    ///
    /// The cache key and the read must name the same files, so the loader
    /// takes the list instead of expanding the globs a second time.
    pub(crate) fn from_inputs(
        name: &str,
        config: &SourceConfig,
        files: &[PathBuf],
    ) -> Result<Self, SourceError> {
        let options = FileOptions::from_config(config)?;
        Self::read(name, &options, files)
    }

    /// Parse `files` and hold the merged series.
    fn read(name: &str, options: &FileOptions<'_>, files: &[PathBuf]) -> Result<Self, SourceError> {
        if files.is_empty() {
            return Err(SourceError::invalid_option(
                "path",
                "no file matched, so there is no tick to read",
            ));
        }
        let parsed: Vec<Result<Loaded, SourceError>> =
            files.par_iter().map(|path| load(path, options)).collect();

        let mut ticks: Vec<Tick> = Vec::new();
        let mut skipped = 0u64;
        let mut symbol = match options.symbol {
            Some(symbol) => Some(
                Symbol::new(symbol)
                    .map_err(|error| SourceError::invalid_option("symbol", error.to_string()))?,
            ),
            None => None,
        };
        for (path, parsed) in files.iter().zip(parsed) {
            let Loaded {
                ticks: file_ticks,
                skipped: file_skipped,
            } = parsed?;
            for tick in &file_ticks {
                match &symbol {
                    Some(expected) if *expected != tick.symbol => {
                        return Err(SourceError::file(
                            path.display(),
                            format!(
                                "symbol '{}' does not match '{}'",
                                tick.symbol.as_str(),
                                expected.as_str()
                            ),
                        ));
                    }
                    Some(_) => {}
                    None => symbol = Some(tick.symbol.clone()),
                }
            }
            ticks.extend(file_ticks);
            skipped += file_skipped;
        }
        sort_by_timestamp(&mut ticks);
        Ok(Self {
            name: name.to_owned(),
            ticks,
            index: 0,
            skipped,
        })
    }
}

impl TickSource for FileSource {
    fn name(&self) -> &str {
        &self.name
    }

    fn skipped(&self) -> u64 {
        self.skipped
    }

    fn ticks(&self) -> Option<&[Tick]> {
        Some(&self.ticks)
    }
}

impl Iterator for FileSource {
    type Item = Result<Tick, SourceError>;

    fn next(&mut self) -> Option<Self::Item> {
        let tick = self.ticks.get(self.index)?;
        self.index += 1;
        Some(Ok(tick.clone()))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let remaining = self.ticks.len() - self.index;
        (remaining, Some(remaining))
    }
}

/// The files this config reads, without reading them.
///
/// The cache keys a source on the bytes its files hold, and it needs that key
/// before deciding whether to read them at all, so expansion has to stand alone.
///
/// # Errors
///
/// [`SourceError::InvalidOption`] when no path is configured, a pattern is
/// invalid, or a literal path names no file.
pub(crate) fn inputs(config: &SourceConfig) -> Result<Vec<PathBuf>, SourceError> {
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
    expand(&patterns)
}

/// What one file contributed.
#[derive(Debug)]
pub(super) struct Loaded {
    pub(super) ticks: Vec<Tick>,
    pub(super) skipped: u64,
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
/// literal path must name a file.  Duplicates across patterns are dropped,
/// keeping first-seen order.
fn expand(patterns: &[String]) -> Result<Vec<PathBuf>, SourceError> {
    let mut files = Vec::new();
    let mut seen = HashSet::new();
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
                return Err(SourceError::invalid_option(
                    "path",
                    format!("{pattern} is not a readable file"),
                ));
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
        return Err(SourceError::invalid_option(
            "path",
            "no file matched, so there is no tick to read",
        ));
    }
    Ok(files)
}

/// Whether a pattern holds a glob metacharacter.
fn has_glob_meta(pattern: &str) -> bool {
    pattern.contains(['*', '?', '['])
}

/// Read one file, dispatching on its extension.
fn load(path: &Path, options: &FileOptions<'_>) -> Result<Loaded, SourceError> {
    let extension = path
        .extension()
        .and_then(|extension| extension.to_str())
        .unwrap_or_default();
    let loaded = if extension.eq_ignore_ascii_case("parquet") {
        parquet_file::load(path, options)?
    } else {
        csv_file::load(path, options)?
    };
    if loaded.ticks.is_empty() {
        return Err(SourceError::file(
            path.display(),
            format!(
                "no tick in the file ({} row(s) skipped); expected tick columns price,timestamp \
                 and optionally symbol,size,side",
                loaded.skipped
            ),
        ));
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

/// Sort the merged series by timestamp, stable so equal instants keep file order
/// and therefore the same intra-bucket open and close.
fn sort_by_timestamp(ticks: &mut [Tick]) {
    if ticks.len() >= PAR_SORT_MIN_TICKS {
        ticks.par_sort_by_key(|tick| tick.timestamp);
    } else {
        ticks.sort_by_key(|tick| tick.timestamp);
    }
}

#[cfg(test)]
mod tests {
    use std::{fs::File, io::Write as _, sync::Arc};

    use arrow_array::{Float64Array, RecordBatch, StringArray, TimestampMillisecondArray};
    use arrow_schema::{DataType, Field, Schema, TimeUnit};
    use parquet::arrow::ArrowWriter;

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
    fn a_parquet_float_lands_on_the_tick_scale() {
        // The bar archive takes the widest price scale and stores each mantissa
        // in eight bytes; a float that keeps its binary tail overflows that and
        // silently disables the cache for every parquet source.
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
                .all(|tick| tick.price.value().scale() <= crate::TICK_SCALE_DP
                    && tick.size.value().scale() <= crate::TICK_SCALE_DP),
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
        // 100.1 and 0.3 have no exact binary form: a float that keeps its tail
        // would report 100.09999999… and a size that never fits a cache column.
        assert_eq!(ticks[0].price.value().normalize().to_string(), "100.1");
        assert_eq!(ticks[0].size.value().normalize().to_string(), "0.3");
        assert_eq!(ticks[0].side, Some(crate::Side::Buy));
        assert_eq!(ticks[1].side, None);
        assert_eq!(
            ticks[1].timestamp.as_millisecond(),
            ticks[0].timestamp.as_millisecond() + 60_000
        );
    }

    /// A two-row parquet file: symbol, price, size, side, millisecond time.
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
