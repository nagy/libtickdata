//! Parquet tick files.
//!
//! Columns are found by name, the same names a CSV header uses, so one vendor
//! can ship either format.  Numbers may be `float64`, `int64` or `decimal128`;
//! an instant may be an Arrow timestamp of any unit or a bare `int64` read in
//! the configured unit.  A row with a null in a required column is skipped and
//! counted, exactly like a malformed CSV row.  Row groups decode in parallel
//! and are combined in file order, so warnings keep file-relative row numbers
//! and come out in file order.

use std::{fs::File, path::Path, time::SystemTime};

use arrow_array::{
    Array, Decimal128Array, Float64Array, Int64Array, LargeStringArray, PrimitiveArray,
    StringArray, TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray, types::ArrowPrimitiveType,
};
use arrow_schema::{DataType, Schema};
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder,
};
use rayon::prelude::*;
use rust_decimal::Decimal;
use tracing::warn;

use super::{
    FileOptions, Loaded, PRICE_COLUMNS, RowProblem, SYMBOL_COLUMNS, TIMESTAMP_COLUMNS,
    TimestampUnit, fold_row_symbol, symbol_mismatch,
};
use crate::{
    source::SourceError,
    tick::{Price, Symbol, TICK_SCALE_DP},
};

/// The column positions resolved once per file.
struct Columns {
    price: usize,
    time: usize,
    symbol: Option<usize>,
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
    Ok((
        Columns {
            price,
            time,
            symbol,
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
    let reader = ParquetRecordBatchReaderBuilder::new_with_metadata(file, metadata.clone())
        .with_row_groups(vec![group.index])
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
