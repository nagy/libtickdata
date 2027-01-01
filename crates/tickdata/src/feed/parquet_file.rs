//! Parquet tick files.
//!
//! Columns are found by name, the same names a CSV header uses, so one vendor
//! can ship either format.  Numbers may be `float64`, `int64` or `decimal128`;
//! an instant may be an Arrow timestamp of any unit or a bare `int64` read in
//! the configured unit.  A row with a null in a required column is skipped and
//! counted, exactly like a malformed CSV row.  Row groups decode in parallel
//! and are combined in file order, so warnings keep file-relative row numbers
//! and come out in file order.
//!
//! The general row path projects only the price, timestamp, and symbol columns.
//! A simple required-column schema (non-null `Decimal128`/`Int64` price,
//! nanosecond timestamp, and a symbol either absent or proven constant by footer
//! statistics, whether configured or inferred) takes the direct column path;
//! clean, sorted, disjoint files can go further and aggregate row groups straight
//! into bars.  Both fast paths fall back to the row path on anything they cannot
//! prove.

use std::{
    fs::File,
    path::{Path, PathBuf},
    time::SystemTime,
};

use arrow_array::{
    Array, Decimal128Array, Float64Array, Int64Array, LargeStringArray, PrimitiveArray,
    StringArray, TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray, types::ArrowPrimitiveType,
};
use arrow_schema::{DataType, Schema, TimeUnit};
use parquet::arrow::{
    ProjectionMask,
    arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder},
};
use rayon::prelude::*;
use rust_decimal::Decimal;
use tracing::warn;

use super::{
    FileOptions, Loaded, PRICE_COLUMNS, RowProblem, SYMBOL_COLUMNS, TIMESTAMP_COLUMNS,
    TimestampUnit, fold_row_symbol, symbol_mismatch,
};
use crate::{
    bar::{OhlcvBar, normalize_bar, price_of_mantissa},
    source::SourceError,
    tick::{Price, Quantity, Symbol, TICK_SCALE_DP, Timestamp},
    timeframe::Timeframe,
};

/// The column positions resolved once per file.
struct Columns {
    price: usize,
    time: usize,
    symbol: Option<usize>,
    roots: Vec<usize>,
    price_root: usize,
    time_root: usize,
    symbol_root: Option<usize>,
}

/// One Parquet file decoded straight into the tick column shape.
pub(super) struct LoadedColumns {
    pub(super) timestamps: Vec<i64>,
    pub(super) mantissas: Vec<i64>,
    pub(super) scale: u32,
    pub(super) symbol: Option<Symbol>,
}

/// One row group's place in the file and its row offset.
#[derive(Clone, Copy)]
struct RowGroup {
    index: usize,
    row_base: usize,
    rows: usize,
}

/// Metadata of the file version every row-group handle must still match.
struct FileSnapshot {
    len: u64,
    modified: Option<SystemTime>,
}

impl FileSnapshot {
    fn of(file: &File, path: &Path) -> Result<Self, SourceError> {
        let metadata = file
            .metadata()
            .map_err(|error| SourceError::file(path.display(), error.to_string()))?;
        Ok(Self {
            len: metadata.len(),
            modified: metadata.modified().ok(),
        })
    }

    fn matches(&self, file: &File) -> bool {
        let Ok(metadata) = file.metadata() else {
            return false;
        };
        metadata.len() == self.len && metadata.modified().ok() == self.modified
    }
}

/// One row group's parsed rows, deferred warnings, and first failure.
struct Chunk {
    rows: Vec<(i64, Decimal)>,
    symbol: Option<Symbol>,
    skipped: u64,
    warnings: Vec<(usize, String)>,
    mismatch: Option<SymbolMismatch>,
    error: Option<SourceError>,
}

/// A symbol conflict inside one row group, resolved against earlier groups.
struct SymbolMismatch {
    local_expected: Option<Symbol>,
    found: String,
}

/// Check the footer, schema, and that the file has at least one row.
pub(super) fn probe(path: &Path, options: &FileOptions<'_>) -> Result<(), SourceError> {
    let file =
        File::open(path).map_err(|error| SourceError::file(path.display(), error.to_string()))?;
    let metadata = ArrowReaderMetadata::load(&file, ArrowReaderOptions::default())
        .map_err(|error| SourceError::file(path.display(), error.to_string()))?;
    let _ = resolve_columns(metadata.schema(), path, options)?;
    if metadata.metadata().file_metadata().num_rows() <= 0 {
        return Err(super::no_tick_error(path, 0));
    }
    Ok(())
}

/// Read one Parquet file.
pub(super) fn load(path: &Path, options: &FileOptions<'_>) -> Result<Loaded, SourceError> {
    loop {
        let file = File::open(path)
            .map_err(|error| SourceError::file(path.display(), error.to_string()))?;
        let snapshot = FileSnapshot::of(&file, path)?;
        let metadata = ArrowReaderMetadata::load(&file, ArrowReaderOptions::default())
            .map_err(|error| SourceError::file(path.display(), error.to_string()))?;
        let (columns, option_symbol) = resolve_columns(metadata.schema(), path, options)?;
        let (row_groups, total_rows) = row_groups(metadata.metadata());
        let handles = row_group_handles(path, file, row_groups.len())?;
        if handles.iter().any(|handle| !snapshot.matches(handle)) {
            continue;
        }
        let parts: Vec<Result<Chunk, SourceError>> = row_groups
            .into_par_iter()
            .zip(handles.into_par_iter())
            .map(|(group, handle)| {
                load_row_group(
                    path,
                    handle,
                    &metadata,
                    group,
                    &columns,
                    options,
                    option_symbol.clone(),
                )
            })
            .collect();
        return combine_chunks(path, total_rows, option_symbol, parts);
    }
}

/// Resolve the columns and the optional configured symbol once per file.
fn resolve_columns(
    schema: &Schema,
    path: &Path,
    options: &FileOptions<'_>,
) -> Result<(Columns, Option<Symbol>), SourceError> {
    // The alias list drives, so a file holding both `date` and `timestamp` reads
    // the one the list prefers instead of whichever came first.
    let find = |names: &[&str]| {
        names.iter().find_map(|name| {
            schema
                .fields()
                .iter()
                .position(|field| field.name().trim().eq_ignore_ascii_case(name))
        })
    };
    let Some(price) = find(PRICE_COLUMNS) else {
        return Err(SourceError::file(
            path.display(),
            "no price column; expected price,timestamp and optionally symbol",
        ));
    };
    let Some(time) = find(TIMESTAMP_COLUMNS) else {
        return Err(SourceError::file(
            path.display(),
            "no timestamp column; expected price,timestamp and optionally symbol",
        ));
    };
    let symbol = find(SYMBOL_COLUMNS);
    if symbol.is_none() && options.symbol.is_none() {
        return Err(SourceError::file(
            path.display(),
            "no symbol column and no `symbol` option",
        ));
    }
    let option_symbol = match options.symbol {
        Some(text) => Some(
            Symbol::new(text)
                .map_err(|error| SourceError::invalid_option("symbol", error.to_string()))?,
        ),
        None => None,
    };
    let mut roots: Vec<usize> = Vec::with_capacity(3);
    if let Some(symbol) = symbol {
        roots.push(symbol);
    }
    roots.push(price);
    roots.push(time);
    roots.sort_unstable();
    let projected = |original: usize| {
        roots
            .iter()
            .position(|root| *root == original)
            .expect("projected column")
    };
    Ok((
        Columns {
            price: projected(price),
            time: projected(time),
            symbol: symbol.map(projected),
            roots,
            price_root: price,
            time_root: time,
            symbol_root: symbol,
        },
        option_symbol,
    ))
}

/// List the row groups and their row offsets for one file.
fn row_groups(
    metadata: &std::sync::Arc<parquet::file::metadata::ParquetMetaData>,
) -> (Vec<RowGroup>, usize) {
    let groups = metadata.row_groups();
    let mut row_groups = Vec::with_capacity(groups.len());
    let mut total_rows = 0usize;
    for group in groups {
        let rows = usize::try_from(group.num_rows()).unwrap_or(0);
        row_groups.push(RowGroup {
            index: row_groups.len(),
            row_base: total_rows,
            rows,
        });
        total_rows += rows;
    }
    (row_groups, total_rows)
}

/// Open every row group's handle from the metadata snapshot.
fn row_group_handles(path: &Path, file: File, count: usize) -> Result<Vec<File>, SourceError> {
    let mut handles = Vec::with_capacity(count);
    if count == 0 {
        return Ok(handles);
    }
    handles.push(file);
    for _ in 1..count {
        handles.push(
            File::open(path)
                .map_err(|error| SourceError::file(path.display(), error.to_string()))?,
        );
    }
    Ok(handles)
}

/// Fold one file's row-group chunks in file order.
fn combine_chunks(
    path: &Path,
    total_rows: usize,
    option_symbol: Option<Symbol>,
    parts: Vec<Result<Chunk, SourceError>>,
) -> Result<Loaded, SourceError> {
    let mut rows = Vec::with_capacity(total_rows);
    let mut symbol = option_symbol;
    let mut skipped = 0u64;
    for part in parts {
        let chunk = part?;
        for (row, reason) in chunk.warnings {
            warn!("{}: row {row}: {reason}", path.display());
        }
        skipped += chunk.skipped;
        if let Some(error) = chunk.error {
            return Err(error);
        }
        if let Some(mismatch) = &chunk.mismatch {
            return Err(mismatch_error(path, symbol.as_ref(), mismatch));
        }
        if let Some(found) = &chunk.symbol {
            match &symbol {
                Some(expected) if expected != found => {
                    return Err(symbol_mismatch(path, symbol.as_ref(), found.as_str()));
                }
                Some(_) => {}
                None => symbol = Some(found.clone()),
            }
        }
        rows.extend(chunk.rows);
    }
    Ok(Loaded {
        rows,
        symbol,
        skipped,
    })
}

/// Resolve a row group's symbol conflict against the file-level symbol.
fn mismatch_error(
    path: &Path,
    file_symbol: Option<&Symbol>,
    mismatch: &SymbolMismatch,
) -> SourceError {
    match (file_symbol, &mismatch.local_expected) {
        (Some(expected), Some(local)) if expected != local => {
            symbol_mismatch(path, Some(expected), local.as_str())
        }
        (Some(expected), _) => symbol_mismatch(path, Some(expected), &mismatch.found),
        (None, Some(local)) => symbol_mismatch(path, Some(local), &mismatch.found),
        (None, None) => symbol_mismatch(path, None, &mismatch.found),
    }
}

/// Read one row group into file order.
fn load_row_group(
    path: &Path,
    file: File,
    metadata: &ArrowReaderMetadata,
    group: RowGroup,
    columns: &Columns,
    options: &FileOptions<'_>,
    symbol: Option<Symbol>,
) -> Result<Chunk, SourceError> {
    let projection =
        ProjectionMask::roots(metadata.parquet_schema(), columns.roots.iter().copied());
    let reader = ParquetRecordBatchReaderBuilder::new_with_metadata(file, metadata.clone())
        .with_row_groups(vec![group.index])
        .with_projection(projection)
        .build()
        .map_err(|error| SourceError::file(path.display(), error.to_string()))?;
    let mut sink = RowSink {
        timestamp_unit: options.timestamp_unit,
        timestamp_unit_explicit: options.timestamp_unit_explicit,
        symbol,
        rows: Vec::with_capacity(group.rows),
        skipped: 0,
        warnings: Vec::new(),
        mismatch: None,
        error: None,
        row_base: group.row_base,
    };
    for batch in reader {
        let batch = match batch {
            Ok(batch) => batch,
            Err(error) => {
                sink.error = Some(SourceError::file(path.display(), error.to_string()));
                break;
            }
        };
        let prices = match Numbers::of(batch.column(columns.price).as_ref(), path, "price") {
            Ok(prices) => prices,
            Err(error) => {
                sink.error = Some(error);
                break;
            }
        };
        let times = match Times::of(batch.column(columns.time).as_ref(), path) {
            Ok(times) => times,
            Err(error) => {
                sink.error = Some(error);
                break;
            }
        };
        let symbol_column = match columns
            .symbol
            .map(|index| Text::of(batch.column(index).as_ref(), path, "symbol"))
            .transpose()
        {
            Ok(symbol_column) => symbol_column,
            Err(error) => {
                sink.error = Some(error);
                break;
            }
        };
        let count = batch.num_rows();
        sink.parse_batch(count, &prices, &times, symbol_column.as_ref());
        sink.row_base += count;
        if sink.mismatch.is_some() {
            break;
        }
    }
    Ok(Chunk {
        rows: sink.rows,
        symbol: sink.symbol,
        skipped: sink.skipped,
        warnings: sink.warnings,
        mismatch: sink.mismatch,
        error: sink.error,
    })
}

/// Accumulates one row group's output.
struct RowSink {
    timestamp_unit: TimestampUnit,
    timestamp_unit_explicit: bool,
    symbol: Option<Symbol>,
    rows: Vec<(i64, Decimal)>,
    skipped: u64,
    warnings: Vec<(usize, String)>,
    mismatch: Option<SymbolMismatch>,
    error: Option<SourceError>,
    row_base: usize,
}

impl RowSink {
    /// Record one skipped row with its file-relative row number.
    fn skip(&mut self, row: usize, reason: impl std::fmt::Display) {
        self.warnings
            .push((self.row_base + row, reason.to_string()));
        self.skipped += 1;
    }

    /// Parse one record batch, dispatching its column types once.
    fn parse_batch(
        &mut self,
        count: usize,
        prices: &Numbers<'_>,
        times: &Times<'_>,
        symbol: Option<&Text<'_>>,
    ) {
        match prices {
            Numbers::Float(values) => self.parse_with_time(*values, count, times, symbol),
            Numbers::Integer(values) => self.parse_with_time(*values, count, times, symbol),
            Numbers::Decimal(column) => self.parse_with_time(column, count, times, symbol),
        }
    }

    /// Dispatch the empty row loop over the instant column's type.
    fn parse_with_time<P: PriceColumn>(
        &mut self,
        prices: &P,
        count: usize,
        times: &Times<'_>,
        symbol: Option<&Text<'_>>,
    ) {
        match times {
            Times::Seconds(values) => self.parse_rows(prices, *values, count, symbol),
            Times::Milliseconds(values) => self.parse_rows(prices, *values, count, symbol),
            Times::Microseconds(values) => self.parse_rows(prices, *values, count, symbol),
            Times::Nanoseconds(values) => self.parse_rows(prices, *values, count, symbol),
            Times::Count(values) => self.parse_rows(prices, *values, count, symbol),
        }
    }

    /// Turn every row of one batch into `(nanoseconds, price)`.
    fn parse_rows<P: PriceColumn, T: TimeColumn>(
        &mut self,
        prices: &P,
        times: &T,
        count: usize,
        symbol_column: Option<&Text<'_>>,
    ) {
        for row in 0..count {
            let Some(price_value) = prices.decimal(row) else {
                self.skip(row, "missing price");
                continue;
            };
            let price = match Price::new(price_value) {
                Ok(price) => price,
                Err(error) => {
                    self.skip(row, error);
                    continue;
                }
            };
            let nanos = match times.nanos(row, self.timestamp_unit, self.timestamp_unit_explicit) {
                TimeReading::Nanos(nanos) => nanos,
                TimeReading::Missing => {
                    self.skip(row, "missing timestamp");
                    continue;
                }
                TimeReading::OutOfRange => {
                    self.skip(row, "timestamp is out of range");
                    continue;
                }
            };
            if let Some(column) = symbol_column {
                let Some(text) = column.get(row) else {
                    self.skip(row, "missing symbol");
                    continue;
                };
                match fold_row_symbol(&mut self.symbol, text) {
                    Ok(()) => {}
                    Err(RowProblem::Skip(reason)) => {
                        self.skip(row, reason);
                        continue;
                    }
                    Err(RowProblem::OtherSymbol(found)) => {
                        self.mismatch = Some(SymbolMismatch {
                            local_expected: self.symbol.clone(),
                            found,
                        });
                        return;
                    }
                }
            }
            self.rows.push((nanos, price.value()));
        }
    }
}

/// A numeric column's row reader.
trait PriceColumn {
    /// Row `row`'s decimal value, or `None` when it is null or unrepresentable.
    fn decimal(&self, row: usize) -> Option<Decimal>;
}

impl PriceColumn for Float64Array {
    fn decimal(&self, row: usize) -> Option<Decimal> {
        if self.is_null(row) {
            return None;
        }
        // A float price carries its binary tail; the tick scale is the one place
        // a `f64` may cross, or every bar keeps 28 digits and the archive's
        // column cannot hold the mantissa.
        Decimal::from_f64_retain(self.value(row)).map(|decimal| decimal.round_dp(TICK_SCALE_DP))
    }
}

impl PriceColumn for Int64Array {
    fn decimal(&self, row: usize) -> Option<Decimal> {
        (!self.is_null(row)).then(|| Decimal::from(self.value(row)))
    }
}

/// The scale-tagged decimal column, so the scale is not matched per row.
struct DecimalColumn<'a> {
    values: &'a Decimal128Array,
    scale: Option<u32>,
}

impl PriceColumn for DecimalColumn<'_> {
    fn decimal(&self, row: usize) -> Option<Decimal> {
        if self.values.is_null(row) {
            return None;
        }
        let scale = self.scale?;
        Decimal::try_from_i128_with_scale(self.values.value(row), scale).ok()
    }
}

/// A numeric column, in whichever Arrow type the file used.
enum Numbers<'a> {
    Float(&'a Float64Array),
    Integer(&'a Int64Array),
    Decimal(DecimalColumn<'a>),
}

impl<'a> Numbers<'a> {
    /// Read `array` as numbers.
    fn of(array: &'a dyn Array, path: &Path, what: &str) -> Result<Self, SourceError> {
        if let Some(values) = array.as_any().downcast_ref::<Float64Array>() {
            return Ok(Self::Float(values));
        }
        if let Some(values) = array.as_any().downcast_ref::<Int64Array>() {
            return Ok(Self::Integer(values));
        }
        if let Some(values) = array.as_any().downcast_ref::<Decimal128Array>() {
            let DataType::Decimal128(_, scale) = values.data_type() else {
                return Ok(Self::Decimal(DecimalColumn {
                    values,
                    scale: None,
                }));
            };
            let scale = u32::try_from(*scale).ok();
            return Ok(Self::Decimal(DecimalColumn { values, scale }));
        }
        Err(SourceError::file(
            path.display(),
            format!("the {what} column is {}, not a number", array.data_type()),
        ))
    }
}

/// What one timestamp cell read as.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TimeReading {
    Nanos(i64),
    Missing,
    OutOfRange,
}

/// A timestamp column's row reader, returning nanoseconds since the epoch.
trait TimeColumn {
    /// Row `row`'s instant in nanoseconds, or why it could not be read.
    fn nanos(&self, row: usize, unit: TimestampUnit, explicit: bool) -> TimeReading;
}

fn scaled_nanos<T: ArrowPrimitiveType<Native = i64>>(
    values: &PrimitiveArray<T>,
    row: usize,
    factor: i128,
) -> TimeReading {
    if values.is_null(row) {
        return TimeReading::Missing;
    }
    let Some(nanos) = i128::from(values.value(row)).checked_mul(factor) else {
        return TimeReading::OutOfRange;
    };
    i64::try_from(nanos).map_or(TimeReading::OutOfRange, TimeReading::Nanos)
}

impl TimeColumn for TimestampSecondArray {
    fn nanos(&self, row: usize, _unit: TimestampUnit, _explicit: bool) -> TimeReading {
        scaled_nanos(self, row, 1_000_000_000)
    }
}

impl TimeColumn for TimestampMillisecondArray {
    fn nanos(&self, row: usize, _unit: TimestampUnit, _explicit: bool) -> TimeReading {
        scaled_nanos(self, row, 1_000_000)
    }
}

impl TimeColumn for TimestampMicrosecondArray {
    fn nanos(&self, row: usize, _unit: TimestampUnit, _explicit: bool) -> TimeReading {
        scaled_nanos(self, row, 1_000)
    }
}

impl TimeColumn for TimestampNanosecondArray {
    fn nanos(&self, row: usize, _unit: TimestampUnit, _explicit: bool) -> TimeReading {
        if self.is_null(row) {
            TimeReading::Missing
        } else {
            TimeReading::Nanos(self.value(row))
        }
    }
}

impl TimeColumn for Int64Array {
    fn nanos(&self, row: usize, unit: TimestampUnit, explicit: bool) -> TimeReading {
        if self.is_null(row) {
            return TimeReading::Missing;
        }
        let count = i128::from(self.value(row));
        super::warn_small_timestamp(count, unit, explicit);
        let factor = match unit {
            TimestampUnit::Second => 1_000_000_000,
            TimestampUnit::Millisecond => 1_000_000,
            TimestampUnit::Microsecond => 1_000,
            TimestampUnit::Nanosecond => 1,
        };
        count
            .checked_mul(factor)
            .map_or(TimeReading::OutOfRange, |nanos| {
                i64::try_from(nanos).map_or(TimeReading::OutOfRange, TimeReading::Nanos)
            })
    }
}

/// An instant column, as the Arrow timestamp it is or a bare integer count.
enum Times<'a> {
    Seconds(&'a TimestampSecondArray),
    Milliseconds(&'a TimestampMillisecondArray),
    Microseconds(&'a TimestampMicrosecondArray),
    Nanoseconds(&'a TimestampNanosecondArray),
    Count(&'a Int64Array),
}

impl<'a> Times<'a> {
    /// Read `array` as instants.
    fn of(array: &'a dyn Array, path: &Path) -> Result<Self, SourceError> {
        let any = array.as_any();
        if let Some(values) = any.downcast_ref::<TimestampSecondArray>() {
            return Ok(Self::Seconds(values));
        }
        if let Some(values) = any.downcast_ref::<TimestampMillisecondArray>() {
            return Ok(Self::Milliseconds(values));
        }
        if let Some(values) = any.downcast_ref::<TimestampMicrosecondArray>() {
            return Ok(Self::Microseconds(values));
        }
        if let Some(values) = any.downcast_ref::<TimestampNanosecondArray>() {
            return Ok(Self::Nanoseconds(values));
        }
        if let Some(values) = any.downcast_ref::<Int64Array>() {
            return Ok(Self::Count(values));
        }
        Err(SourceError::file(
            path.display(),
            format!(
                "the timestamp column is {}, not a timestamp or int64",
                array.data_type()
            ),
        ))
    }
}

/// A text column, in whichever Arrow string type the file used.
enum Text<'a> {
    Utf8(&'a StringArray),
    Large(&'a LargeStringArray),
}

impl<'a> Text<'a> {
    /// Read `array` as text.
    fn of(array: &'a dyn Array, path: &Path, what: &str) -> Result<Self, SourceError> {
        if let Some(values) = array.as_any().downcast_ref::<StringArray>() {
            return Ok(Self::Utf8(values));
        }
        if let Some(values) = array.as_any().downcast_ref::<LargeStringArray>() {
            return Ok(Self::Large(values));
        }
        Err(SourceError::file(
            path.display(),
            format!("the {what} column is {}, not a string", array.data_type()),
        ))
    }

    /// Row `row`'s text, trimmed, or `None` when it is null.
    fn get(&self, row: usize) -> Option<&str> {
        match self {
            Self::Utf8(values) => (!values.is_null(row)).then(|| values.value(row).trim()),
            Self::Large(values) => (!values.is_null(row)).then(|| values.value(row).trim()),
        }
    }
}

/// Fast-path price column kind.
#[derive(Clone, Copy)]
enum FastPrice {
    Decimal128,
    Int64,
}

/// What the fast column path needs from the file schema.
struct FastPlan {
    price: FastPrice,
    price_pos: usize,
    time_pos: usize,
    roots: Vec<usize>,
    scale: u32,
    symbol: Symbol,
}

/// One row group's decoded columns.
struct ColumnChunk {
    timestamps: Vec<i64>,
    mantissas: Vec<i64>,
}

/// Read one Parquet file directly into tick columns when the schema allows it.
///
/// `None` means the caller should take the general row path: the file has a
/// schema, price type, timestamp type, nullable columns, or symbol column this
/// fast path does not prove, or a row needs the general skip/warning path.
/// The fast path requires non-nullable `price` + `timestamp` columns and, when
/// the file carries a symbol column, footer statistics proving every row's
/// symbol is constant (and matches the configured symbol when one is set).
pub(super) fn try_load_columns(
    path: &Path,
    options: &FileOptions<'_>,
) -> Result<Option<LoadedColumns>, SourceError> {
    loop {
        let file = File::open(path)
            .map_err(|error| SourceError::file(path.display(), error.to_string()))?;
        let snapshot = FileSnapshot::of(&file, path)?;
        let metadata = ArrowReaderMetadata::load(&file, ArrowReaderOptions::default())
            .map_err(|error| SourceError::file(path.display(), error.to_string()))?;
        let (columns, option_symbol) = resolve_columns(metadata.schema(), path, options)?;
        let Some(plan) = fast_plan(&metadata, &columns, option_symbol.as_ref()) else {
            return Ok(None);
        };
        let (row_groups, total_rows) = row_groups(metadata.metadata());
        let handles = row_group_handles(path, file, row_groups.len())?;
        if handles.iter().any(|handle| !snapshot.matches(handle)) {
            continue;
        }
        let parts: Vec<Result<Option<ColumnChunk>, SourceError>> = row_groups
            .into_par_iter()
            .zip(handles.into_par_iter())
            .map(|(group, handle)| load_row_group_columns(path, handle, &metadata, group, &plan))
            .collect();
        let mut timestamps = Vec::with_capacity(total_rows);
        let mut mantissas = Vec::with_capacity(total_rows);
        for part in parts {
            let Some(chunk) = part? else {
                return Ok(None);
            };
            timestamps.extend_from_slice(&chunk.timestamps);
            mantissas.extend_from_slice(&chunk.mantissas);
        }
        if timestamps.is_empty() {
            return Ok(None);
        }
        return Ok(Some(LoadedColumns {
            timestamps,
            mantissas,
            scale: plan.scale,
            symbol: Some(plan.symbol),
        }));
    }
}

/// Resolve the fast-path shape, or `None` to fall back to the row path.
fn fast_plan(
    metadata: &ArrowReaderMetadata,
    columns: &Columns,
    option_symbol: Option<&Symbol>,
) -> Option<FastPlan> {
    let schema = metadata.schema();
    let price_field = schema.field(columns.price_root);
    let time_field = schema.field(columns.time_root);
    if price_field.is_nullable() || time_field.is_nullable() {
        return None;
    }
    let (price, scale) = if let DataType::Decimal128(_, scale) = price_field.data_type() {
        let scale = u32::try_from(*scale).ok()?;
        if scale > 28 {
            return None;
        }
        (FastPrice::Decimal128, scale)
    } else if matches!(price_field.data_type(), DataType::Int64) {
        (FastPrice::Int64, 0)
    } else {
        return None;
    };
    if !matches!(
        time_field.data_type(),
        DataType::Timestamp(TimeUnit::Nanosecond, _)
    ) {
        return None;
    }
    let symbol = if let Some(root) = columns.symbol_root {
        let found = constant_symbol(metadata, root)?;
        if let Some(configured) = option_symbol
            && configured.as_str() != found.as_str()
        {
            return None;
        }
        found
    } else {
        option_symbol?.clone()
    };
    let mut roots = vec![columns.price_root, columns.time_root];
    roots.sort_unstable();
    let price_pos = roots.iter().position(|root| *root == columns.price_root)?;
    let time_pos = roots.iter().position(|root| *root == columns.time_root)?;
    Some(FastPlan {
        price,
        price_pos,
        time_pos,
        roots,
        scale,
        symbol,
    })
}

/// Return the symbol the footer proves constant across every row of a required string column.
fn constant_symbol(metadata: &ArrowReaderMetadata, root: usize) -> Option<Symbol> {
    let schema = metadata.schema();
    let field = schema.field(root);
    if field.is_nullable() || !matches!(field.data_type(), DataType::Utf8 | DataType::LargeUtf8) {
        return None;
    }
    let parquet_schema = metadata.parquet_schema();
    let leaf = parquet_schema.columns().iter().position(|column| {
        let parts = column.path().parts();
        parts.len() == 1 && &parts[0] == field.name()
    })?;
    let descriptor = parquet_schema.column(leaf);
    if descriptor.max_def_level() != 0 || descriptor.max_rep_level() != 0 {
        return None;
    }
    let row_groups = metadata.metadata().row_groups();
    if row_groups.is_empty() {
        return None;
    }
    let mut symbol: Option<Symbol> = None;
    for group in row_groups {
        if group.num_rows() <= 0 {
            return None;
        }
        let stats = group.column(leaf).statistics()?;
        if stats.physical_type() != parquet::basic::Type::BYTE_ARRAY
            || !stats.min_is_exact()
            || !stats.max_is_exact()
        {
            return None;
        }
        let min = stats.min_bytes_opt()?;
        let max = stats.max_bytes_opt()?;
        if min != max {
            return None;
        }
        let text = std::str::from_utf8(min).ok()?.trim();
        let found = Symbol::new(text).ok()?;
        if let Some(previous) = &symbol {
            if previous.as_str() != found.as_str() {
                return None;
            }
        } else {
            symbol = Some(found);
        }
    }
    symbol
}

/// One file prepared for the direct row-group-to-bars fast path.
struct FastFile {
    path: PathBuf,
    snapshot: FileSnapshot,
    metadata: ArrowReaderMetadata,
    plan: FastPlan,
}

/// One row group's bars before conversion to the public bar shape.
#[derive(Clone, Copy)]
struct RawBar {
    start: i64,
    end: i64,
    open: i64,
    high: i64,
    low: i64,
    close: i64,
    ticks: u64,
}

/// Bars produced by one row group.
struct GroupBars {
    bars: Vec<RawBar>,
    first_ts: i64,
    last_ts: i64,
    count: u64,
}

/// Aggregate Parquet row groups directly into bars when the files permit it.
///
/// `None` means the caller should use the general tick-series path.  This fast
/// path handles non-nullable Decimal128/Int64 prices and nanosecond timestamps,
/// one symbol proven constant by footer statistics (configured, or inferred
/// when the option is absent), sorted non-overlapping row groups, and clean rows
/// with no skipped values.
#[allow(
    clippy::too_many_lines,
    reason = "one linear setup/combine flow is clearer than split state"
)]
pub(super) fn try_load_bars(
    paths: &[PathBuf],
    options: &FileOptions<'_>,
    timeframe: Timeframe,
) -> Result<Option<(Vec<OhlcvBar>, u64)>, SourceError> {
    let Some(length) = timeframe.to_nanos() else {
        return Ok(None);
    };
    if paths.is_empty() {
        return Ok(None);
    }
    let mut files = Vec::with_capacity(paths.len());
    let mut symbol: Option<Symbol> = None;
    for path in paths {
        let file = File::open(path)
            .map_err(|error| SourceError::file(path.display(), error.to_string()))?;
        let snapshot = FileSnapshot::of(&file, path)?;
        let metadata = ArrowReaderMetadata::load(&file, ArrowReaderOptions::default())
            .map_err(|error| SourceError::file(path.display(), error.to_string()))?;
        let (columns, option_symbol) = resolve_columns(metadata.schema(), path, options)?;
        let Some(plan) = fast_plan(&metadata, &columns, option_symbol.as_ref()) else {
            return Ok(None);
        };
        if metadata.metadata().file_metadata().num_rows() <= 0 {
            return Ok(None);
        }
        if let Some(known) = &symbol {
            if known.as_str() != plan.symbol.as_str() {
                return Ok(None);
            }
        } else {
            symbol = Some(plan.symbol.clone());
        }
        files.push(FastFile {
            path: path.clone(),
            snapshot,
            metadata,
            plan,
        });
    }
    let Some(symbol) = symbol else {
        return Ok(None);
    };
    let scale = files.iter().map(|file| file.plan.scale).max().unwrap_or(0);
    let mut tasks: Vec<(usize, usize)> = Vec::new();
    for (index, file) in files.iter().enumerate() {
        for rg in 0..file.metadata.metadata().num_row_groups() {
            tasks.push((index, rg));
        }
    }
    let parts: Vec<Result<Option<GroupBars>, SourceError>> = tasks
        .par_iter()
        .map(|&(index, rg)| load_row_group_bars(&files[index], rg, timeframe, length, scale))
        .collect();
    let mut raw: Vec<RawBar> = Vec::new();
    let mut last_ts: Option<i64> = None;
    for part in parts {
        let Some(group) = part? else {
            return Ok(None);
        };
        if group.count == 0 {
            return Ok(None);
        }
        if let Some(previous) = last_ts
            && group.first_ts < previous
        {
            return Ok(None);
        }
        last_ts = Some(group.last_ts);
        for bar in group.bars {
            if let Some(previous) = raw.last_mut()
                && previous.start == bar.start
            {
                previous.high = previous.high.max(bar.high);
                previous.low = previous.low.min(bar.low);
                previous.close = bar.close;
                previous.ticks += bar.ticks;
                continue;
            }
            if let Some(previous) = raw.last()
                && bar.start < previous.start
            {
                return Ok(None);
            }
            raw.push(bar);
        }
    }
    if raw.is_empty() {
        return Ok(None);
    }
    let mut bars = Vec::with_capacity(raw.len());
    for bar in raw {
        let Ok(ts_open) = Timestamp::from_nanosecond(i128::from(bar.start)) else {
            return Ok(None);
        };
        let Ok(ts_close) = Timestamp::from_nanosecond(i128::from(bar.end)) else {
            return Ok(None);
        };
        let mut output = OhlcvBar {
            symbol: symbol.clone(),
            open: price_of_mantissa(bar.open, scale),
            high: price_of_mantissa(bar.high, scale),
            low: price_of_mantissa(bar.low, scale),
            close: price_of_mantissa(bar.close, scale),
            volume: Quantity::zero(),
            ts_open,
            ts_close,
            tick_count: bar.ticks,
        };
        normalize_bar(&mut output);
        bars.push(output);
    }
    Ok(Some((bars, 0)))
}

/// Decode and aggregate one row group directly into raw bars.
#[allow(
    clippy::too_many_lines,
    reason = "the row loop keeps the price and timestamp dispatch together"
)]
fn load_row_group_bars(
    file: &FastFile,
    rg: usize,
    timeframe: Timeframe,
    length: i64,
    target_scale: u32,
) -> Result<Option<GroupBars>, SourceError> {
    let handle = File::open(&file.path)
        .map_err(|error| SourceError::file(file.path.display(), error.to_string()))?;
    if !file.snapshot.matches(&handle) {
        return Ok(None);
    }
    let projection = ProjectionMask::roots(
        file.metadata.parquet_schema(),
        file.plan.roots.iter().copied(),
    );
    let reader = ParquetRecordBatchReaderBuilder::new_with_metadata(handle, file.metadata.clone())
        .with_row_groups(vec![rg])
        .with_projection(projection)
        .build()
        .map_err(|error| SourceError::file(file.path.display(), error.to_string()))?;
    let scale_shift = target_scale.saturating_sub(file.plan.scale);
    let factor = 10i64.checked_pow(scale_shift);
    let mut bars: Vec<RawBar> = Vec::new();
    let mut open: Option<RawBar> = None;
    let mut first_ts = 0i64;
    let mut last_ts = 0i64;
    let mut count = 0u64;
    let mut has_ts = false;
    for batch in reader {
        let batch =
            batch.map_err(|error| SourceError::file(file.path.display(), error.to_string()))?;
        let num_rows = batch.num_rows();
        let Some(times) = batch
            .column(file.plan.time_pos)
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
        else {
            return Ok(None);
        };
        match file.plan.price {
            FastPrice::Decimal128 => {
                let Some(prices) = batch
                    .column(file.plan.price_pos)
                    .as_any()
                    .downcast_ref::<Decimal128Array>()
                else {
                    return Ok(None);
                };
                for row in 0..num_rows {
                    if prices.is_null(row) || times.is_null(row) {
                        return Ok(None);
                    }
                    let Ok(mantissa) = i64::try_from(prices.value(row)) else {
                        return Ok(None);
                    };
                    if mantissa <= 0 {
                        return Ok(None);
                    }
                    if !push_tick(
                        &mut bars,
                        &mut open,
                        times.value(row),
                        mantissa,
                        timeframe,
                        length,
                        &mut first_ts,
                        &mut last_ts,
                        &mut count,
                        &mut has_ts,
                    ) {
                        return Ok(None);
                    }
                }
            }
            FastPrice::Int64 => {
                let Some(prices) = batch
                    .column(file.plan.price_pos)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                else {
                    return Ok(None);
                };
                for row in 0..num_rows {
                    if prices.is_null(row) || times.is_null(row) {
                        return Ok(None);
                    }
                    let mantissa = prices.value(row);
                    if mantissa <= 0 {
                        return Ok(None);
                    }
                    if !push_tick(
                        &mut bars,
                        &mut open,
                        times.value(row),
                        mantissa,
                        timeframe,
                        length,
                        &mut first_ts,
                        &mut last_ts,
                        &mut count,
                        &mut has_ts,
                    ) {
                        return Ok(None);
                    }
                }
            }
        }
    }
    if let Some(last) = open {
        bars.push(last);
    }
    if count == 0 {
        return Ok(None);
    }
    if scale_shift > 0 {
        let Some(factor) = factor else {
            return Ok(None);
        };
        for bar in &mut bars {
            let (Some(open), Some(high), Some(low), Some(close)) = (
                bar.open.checked_mul(factor),
                bar.high.checked_mul(factor),
                bar.low.checked_mul(factor),
                bar.close.checked_mul(factor),
            ) else {
                return Ok(None);
            };
            bar.open = open;
            bar.high = high;
            bar.low = low;
            bar.close = close;
        }
    }
    Ok(Some(GroupBars {
        bars,
        first_ts,
        last_ts,
        count,
    }))
}

/// Fold one valid tick into the open bar, rejecting unsorted input.
#[allow(
    clippy::too_many_arguments,
    reason = "the row loop state stays in locals instead of a temporary struct"
)]
fn push_tick(
    bars: &mut Vec<RawBar>,
    open: &mut Option<RawBar>,
    ts: i64,
    mantissa: i64,
    timeframe: Timeframe,
    length: i64,
    first_ts: &mut i64,
    last_ts: &mut i64,
    count: &mut u64,
    has_ts: &mut bool,
) -> bool {
    if *has_ts && ts < *last_ts {
        return false;
    }
    if !*has_ts {
        *first_ts = ts;
    }
    *last_ts = ts;
    *has_ts = true;
    *count += 1;
    if let Some(current) = open.as_mut() {
        if ts < current.start {
            return false;
        }
        if ts < current.end {
            if mantissa > current.high {
                current.high = mantissa;
            }
            if mantissa < current.low {
                current.low = mantissa;
            }
            current.close = mantissa;
            current.ticks += 1;
            return true;
        }
    }
    let Some(start) = timeframe.bucket_start(i128::from(ts)) else {
        return false;
    };
    let Some(end) = start.checked_add(length) else {
        return false;
    };
    if let Some(current) = open.as_mut()
        && start == current.start
    {
        if mantissa > current.high {
            current.high = mantissa;
        }
        if mantissa < current.low {
            current.low = mantissa;
        }
        current.close = mantissa;
        current.ticks += 1;
        return true;
    }
    if let Some(previous) = open.take() {
        bars.push(previous);
    }
    *open = Some(RawBar {
        start,
        end,
        open: mantissa,
        high: mantissa,
        low: mantissa,
        close: mantissa,
        ticks: 1,
    });
    true
}

/// Decode one row group into timestamp and price-mantissa columns.
fn load_row_group_columns(
    path: &Path,
    file: File,
    metadata: &ArrowReaderMetadata,
    group: RowGroup,
    plan: &FastPlan,
) -> Result<Option<ColumnChunk>, SourceError> {
    let projection = ProjectionMask::roots(metadata.parquet_schema(), plan.roots.iter().copied());
    let reader = ParquetRecordBatchReaderBuilder::new_with_metadata(file, metadata.clone())
        .with_row_groups(vec![group.index])
        .with_projection(projection)
        .build()
        .map_err(|error| SourceError::file(path.display(), error.to_string()))?;
    let mut timestamps = Vec::with_capacity(group.rows);
    let mut mantissas = Vec::with_capacity(group.rows);
    for batch in reader {
        let batch = batch.map_err(|error| SourceError::file(path.display(), error.to_string()))?;
        let count = batch.num_rows();
        let Some(times) = batch
            .column(plan.time_pos)
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
        else {
            return Ok(None);
        };
        match plan.price {
            FastPrice::Decimal128 => {
                let Some(prices) = batch
                    .column(plan.price_pos)
                    .as_any()
                    .downcast_ref::<Decimal128Array>()
                else {
                    return Ok(None);
                };
                for row in 0..count {
                    if prices.is_null(row) || times.is_null(row) {
                        return Ok(None);
                    }
                    let Ok(mantissa) = i64::try_from(prices.value(row)) else {
                        return Ok(None);
                    };
                    if mantissa <= 0 {
                        return Ok(None);
                    }
                    timestamps.push(times.value(row));
                    mantissas.push(mantissa);
                }
            }
            FastPrice::Int64 => {
                let Some(prices) = batch
                    .column(plan.price_pos)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                else {
                    return Ok(None);
                };
                for row in 0..count {
                    if prices.is_null(row) || times.is_null(row) {
                        return Ok(None);
                    }
                    let mantissa = prices.value(row);
                    if mantissa <= 0 {
                        return Ok(None);
                    }
                    timestamps.push(times.value(row));
                    mantissas.push(mantissa);
                }
            }
        }
    }
    Ok(Some(ColumnChunk {
        timestamps,
        mantissas,
    }))
}

#[cfg(test)]
mod tests {
    use super::{TimeColumn, TimeReading, TimestampSecondArray, TimestampUnit};

    #[test]
    fn scaled_timestamps_distinguish_missing_and_out_of_range() {
        let seconds = TimestampSecondArray::from(vec![Some(1), None, Some(10_000_000_000)]);
        let read = |row| seconds.nanos(row, TimestampUnit::Nanosecond, true);
        assert_eq!(read(0), TimeReading::Nanos(1_000_000_000));
        assert_eq!(read(1), TimeReading::Missing);
        assert_eq!(read(2), TimeReading::OutOfRange);
    }
}
