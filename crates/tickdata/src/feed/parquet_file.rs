//! Parquet tick files.
//!
//! Columns are found by name, the same names a CSV header uses, so one vendor
//! can ship either format.  Numbers may be `float64`, `int64` or `decimal128`;
//! an instant may be an Arrow timestamp of any unit or a bare `int64` read in
//! the configured unit.  A row with a null in a required column is skipped and
//! counted, exactly like a malformed CSV row.

use std::path::Path;

use arrow_array::{
    Array, Decimal128Array, Float64Array, Int64Array, LargeStringArray, PrimitiveArray,
    StringArray, TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray, types::ArrowPrimitiveType,
};
use arrow_schema::DataType;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use rust_decimal::Decimal;
use tracing::warn;

use super::{
    FileOptions, Loaded, PRICE_COLUMNS, SIDE_COLUMNS, SIZE_COLUMNS, SYMBOL_COLUMNS,
    TIMESTAMP_COLUMNS, TimestampUnit,
};
use crate::{
    source::SourceError,
    tick::{Price, Quantity, Side, Symbol, TICK_SCALE_DP, Tick, Timestamp},
};

/// Read one Parquet file.
pub(super) fn load(path: &Path, options: &FileOptions<'_>) -> Result<Loaded, SourceError> {
    let file = std::fs::File::open(path)
        .map_err(|error| SourceError::file(path.display(), error.to_string()))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|error| SourceError::file(path.display(), error.to_string()))?;
    let reader = builder
        .build()
        .map_err(|error| SourceError::file(path.display(), error.to_string()))?;

    let mut ticks = Vec::new();
    let mut skipped = 0u64;
    // A row number counted from the start of the file, not of its batch: the
    // number a user greps for has to name where the row is.
    let mut row_base = 0usize;
    for batch in reader {
        let batch = batch.map_err(|error| SourceError::file(path.display(), error.to_string()))?;
        let schema = batch.schema();
        // The alias list drives, so a file holding both `date` and `timestamp`
        // reads the one the list prefers instead of whichever came first.
        let find = |names: &[&str]| {
            names.iter().find_map(|name| {
                schema
                    .fields()
                    .iter()
                    .position(|field| field.name().trim().eq_ignore_ascii_case(name))
            })
        };
        let Some(price_index) = find(PRICE_COLUMNS) else {
            return Err(SourceError::file(
                path.display(),
                "no price column; expected price,timestamp and optionally symbol,size,side",
            ));
        };
        let Some(time_index) = find(TIMESTAMP_COLUMNS) else {
            return Err(SourceError::file(
                path.display(),
                "no timestamp column; expected price,timestamp and optionally symbol,size,side",
            ));
        };

        let price_column = Numbers::of(batch.column(price_index).as_ref(), path, "price")?;
        let time_column = Times::of(batch.column(time_index).as_ref(), path)?;
        let symbol_column = find(SYMBOL_COLUMNS)
            .map(|index| Text::of(batch.column(index).as_ref(), path, "symbol"))
            .transpose()?;
        let quantity_column = find(SIZE_COLUMNS)
            .map(|index| Numbers::of(batch.column(index).as_ref(), path, "size"))
            .transpose()?;
        let side_column = find(SIDE_COLUMNS)
            .map(|index| Text::of(batch.column(index).as_ref(), path, "side"))
            .transpose()?;
        if symbol_column.is_none() && options.symbol.is_none() {
            return Err(SourceError::file(
                path.display(),
                "no symbol column and no `symbol` option",
            ));
        }

        for row in 0..batch.num_rows() {
            let row_result = row_tick(
                row,
                &price_column,
                &time_column,
                symbol_column.as_ref(),
                quantity_column.as_ref(),
                side_column.as_ref(),
                options,
            );
            match row_result {
                Some(Ok(tick)) => ticks.push(tick),
                Some(Err(reason)) => {
                    warn!("{}: row {}: {reason}", path.display(), row_base + row);
                    skipped += 1;
                }
                None => skipped += 1,
            }
        }
        row_base += batch.num_rows();
    }
    Ok(Loaded { ticks, skipped })
}

/// One row as a tick.
///
/// `None` when a required value is null, `Some(Err(..))` when it is present but
/// unreadable.
fn row_tick(
    row: usize,
    price_column: &Numbers,
    time_column: &Times,
    symbol_column: Option<&Text>,
    quantity_column: Option<&Numbers>,
    side_column: Option<&Text>,
    options: &FileOptions<'_>,
) -> Option<Result<Tick, String>> {
    let price = price_column.get(row)?;
    let instant = time_column.get(row, options.timestamp_unit, options.timestamp_unit_explicit)?;
    let symbol = match symbol_column {
        Some(column) => {
            let text = column.get(row)?;
            if text.is_empty() {
                return Some(Err("symbol is empty".to_owned()));
            }
            match Symbol::new(text) {
                Ok(symbol) => symbol,
                Err(error) => return Some(Err(error.to_string())),
            }
        }
        None => match Symbol::new(options.symbol?) {
            Ok(symbol) => symbol,
            Err(error) => return Some(Err(error.to_string())),
        },
    };
    let size = match quantity_column {
        Some(column) => match column.get(row) {
            Some(quantity) => match Quantity::new(quantity) {
                Ok(quantity) => quantity,
                Err(error) => return Some(Err(error.to_string())),
            },
            None => Quantity::zero(),
        },
        None => Quantity::zero(),
    };
    let parsed_side = match side_column {
        Some(column) => match column.get(row).filter(|text| !text.is_empty()) {
            None => None,
            Some(text) => match text.parse::<Side>() {
                Ok(value) => Some(value),
                Err(error) => return Some(Err(error.to_string())),
            },
        },
        None => None,
    };
    Some(Ok(Tick {
        symbol,
        timestamp: instant,
        price: match Price::new(price) {
            Ok(price) => price,
            Err(error) => return Some(Err(error.to_string())),
        },
        size,
        side: parsed_side,
    }))
}

/// A numeric column, in whichever Arrow type the file used.
enum Numbers {
    Float(Float64Array),
    Integer(Int64Array),
    Decimal(Decimal128Array),
}

impl Numbers {
    /// Read `array` as numbers.
    fn of(array: &dyn Array, path: &Path, what: &str) -> Result<Self, SourceError> {
        if let Some(values) = array.as_any().downcast_ref::<Float64Array>() {
            return Ok(Self::Float(values.clone()));
        }
        if let Some(values) = array.as_any().downcast_ref::<Int64Array>() {
            return Ok(Self::Integer(values.clone()));
        }
        if let Some(values) = array.as_any().downcast_ref::<Decimal128Array>() {
            return Ok(Self::Decimal(values.clone()));
        }
        Err(SourceError::file(
            path.display(),
            format!("the {what} column is {}, not a number", array.data_type()),
        ))
    }

    /// Row `row`'s value, or `None` when it is null.
    fn get(&self, row: usize) -> Option<Decimal> {
        match self {
            Self::Float(values) => {
                if values.is_null(row) {
                    return None;
                }
                // A float price carries its binary tail; the tick scale is the
                // one place a `f64` may cross, or every bar keeps 28 digits and
                // the archive's column cannot hold the mantissa.
                Decimal::from_f64_retain(values.value(row))
                    .map(|decimal| decimal.round_dp(TICK_SCALE_DP))
            }
            Self::Integer(values) => {
                if values.is_null(row) {
                    return None;
                }
                Some(Decimal::from(values.value(row)))
            }
            Self::Decimal(values) => {
                if values.is_null(row) {
                    return None;
                }
                let DataType::Decimal128(_, scale) = values.data_type() else {
                    return None;
                };
                let scale = u32::try_from(*scale).ok()?;
                Decimal::try_from_i128_with_scale(values.value(row), scale).ok()
            }
        }
    }
}

/// An instant column, as the Arrow timestamp it is or a bare integer count.
enum Times {
    Seconds(TimestampSecondArray),
    Milliseconds(TimestampMillisecondArray),
    Microseconds(TimestampMicrosecondArray),
    Nanoseconds(TimestampNanosecondArray),
    Count(Int64Array),
}

impl Times {
    /// Read `array` as instants.
    fn of(array: &dyn Array, path: &Path) -> Result<Self, SourceError> {
        let any = array.as_any();
        if let Some(values) = any.downcast_ref::<TimestampSecondArray>() {
            return Ok(Self::Seconds(values.clone()));
        }
        if let Some(values) = any.downcast_ref::<TimestampMillisecondArray>() {
            return Ok(Self::Milliseconds(values.clone()));
        }
        if let Some(values) = any.downcast_ref::<TimestampMicrosecondArray>() {
            return Ok(Self::Microseconds(values.clone()));
        }
        if let Some(values) = any.downcast_ref::<TimestampNanosecondArray>() {
            return Ok(Self::Nanoseconds(values.clone()));
        }
        if let Some(values) = any.downcast_ref::<Int64Array>() {
            return Ok(Self::Count(values.clone()));
        }
        Err(SourceError::file(
            path.display(),
            format!(
                "the timestamp column is {}, not a timestamp or int64",
                array.data_type()
            ),
        ))
    }

    /// Row `row`'s instant, or `None` when it is null or out of range.
    fn get(&self, row: usize, unit: TimestampUnit, explicit: bool) -> Option<Timestamp> {
        let nanos = match self {
            Self::Seconds(values) => count(values, row)?.checked_mul(1_000_000_000)?,
            Self::Milliseconds(values) => count(values, row)?.checked_mul(1_000_000)?,
            Self::Microseconds(values) => count(values, row)?.checked_mul(1_000)?,
            Self::Nanoseconds(values) => count(values, row)?,
            Self::Count(values) => {
                let count = count(values, row)?;
                super::warn_small_timestamp(count, unit, explicit);
                let factor = match unit {
                    TimestampUnit::Second => 1_000_000_000,
                    TimestampUnit::Millisecond => 1_000_000,
                    TimestampUnit::Microsecond => 1_000,
                    TimestampUnit::Nanosecond => 1,
                };
                count.checked_mul(factor)?
            }
        };
        Timestamp::from_nanosecond(nanos).ok()
    }
}

/// A text column, in whichever Arrow string type the file used.
enum Text {
    Utf8(StringArray),
    Large(LargeStringArray),
}

impl Text {
    /// Read `array` as text.
    fn of(array: &dyn Array, path: &Path, what: &str) -> Result<Self, SourceError> {
        if let Some(values) = array.as_any().downcast_ref::<StringArray>() {
            return Ok(Self::Utf8(values.clone()));
        }
        if let Some(values) = array.as_any().downcast_ref::<LargeStringArray>() {
            return Ok(Self::Large(values.clone()));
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

/// Row `row`'s `i64` value, or `None` when it is null.
fn count<T>(values: &PrimitiveArray<T>, row: usize) -> Option<i128>
where
    T: ArrowPrimitiveType<Native = i64>,
{
    (!values.is_null(row)).then(|| i128::from(values.value(row)))
}
