//! CSV tick files.
//!
//! The header names the columns, so a vendor's column order does not matter and
//! a missing optional column is simply absent:
//!
//! ```csv
//! symbol,price,size,side,timestamp
//! ES,4775.25,2,buy,2024-01-01T00:00:00Z
//! ```
//!
//! `price` and `timestamp` are required.  `symbol` falls back to the source's
//! `symbol` option, `size` to zero, and `side` to nothing.  A timestamp is RFC
//! 3339 or a bare integer in the configured unit.

use std::{fs::File, io::BufReader, path::Path};

use rust_decimal::Decimal;
use tracing::warn;

use super::{
    FileOptions, Loaded, PRICE_COLUMNS, SIDE_COLUMNS, SIZE_COLUMNS, SYMBOL_COLUMNS,
    TIMESTAMP_COLUMNS, timestamp,
};
use crate::{
    source::SourceError,
    tick::{Price, Quantity, Side, Symbol, Tick},
};

/// Where one field sits in a record.
struct Columns {
    timestamp: usize,
    price: usize,
    symbol: Option<usize>,
    size: Option<usize>,
    side: Option<usize>,
}

impl Columns {
    /// Resolve the columns from the header row.
    fn of(headers: &csv::StringRecord) -> Option<Self> {
        // The alias list drives, so a file holding both `date` and `timestamp`
        // reads the one the list prefers instead of whichever came first.
        let find = |names: &[&str]| {
            names.iter().find_map(|name| {
                headers
                    .iter()
                    .position(|header| header.trim().eq_ignore_ascii_case(name))
            })
        };
        Some(Self {
            timestamp: find(TIMESTAMP_COLUMNS)?,
            price: find(PRICE_COLUMNS)?,
            symbol: find(SYMBOL_COLUMNS),
            size: find(SIZE_COLUMNS),
            side: find(SIDE_COLUMNS),
        })
    }
}

/// Read one CSV file.
pub(super) fn load(path: &Path, options: &FileOptions<'_>) -> Result<Loaded, SourceError> {
    let file =
        File::open(path).map_err(|error| SourceError::file(path.display(), error.to_string()))?;
    let mut reader = csv::ReaderBuilder::new()
        .has_headers(true)
        .flexible(true)
        .from_reader(BufReader::new(file));
    let headers = reader
        .headers()
        .map_err(|error| SourceError::file(path.display(), error.to_string()))?
        .clone();
    let Some(columns) = Columns::of(&headers) else {
        return Err(SourceError::file(
            path.display(),
            format!(
                "no price or timestamp column in header {headers:?}; expected price,timestamp and \
                 optionally symbol,size,side"
            ),
        ));
    };

    let mut ticks = Vec::new();
    let mut skipped = 0u64;
    for (index, record) in reader.records().enumerate() {
        let record = match record {
            Ok(record) => record,
            Err(error) => {
                warn!("{}: line {}: {error}", path.display(), index + 2);
                skipped += 1;
                continue;
            }
        };
        match row(&record, &columns, options) {
            Ok(tick) => ticks.push(tick),
            Err(reason) => {
                warn!("{}: line {}: {reason}", path.display(), index + 2);
                skipped += 1;
            }
        }
    }
    Ok(Loaded { ticks, skipped })
}

/// One record as a tick, or why it is not one.
fn row(
    record: &csv::StringRecord,
    columns: &Columns,
    options: &FileOptions<'_>,
) -> Result<Tick, String> {
    let field = |index: usize| record.get(index).map(str::trim);

    let price: Decimal = field(columns.price)
        .ok_or("missing price")?
        .parse()
        .map_err(|_| "price is not a decimal".to_owned())?;
    let instant = timestamp(
        field(columns.timestamp).ok_or("missing timestamp")?,
        options.timestamp_unit,
    )
    .ok_or("timestamp is not RFC 3339 or an integer in the configured unit")?;
    let symbol = match columns.symbol {
        Some(index) => {
            let text = field(index).ok_or("missing symbol")?;
            if text.is_empty() {
                return Err("symbol is empty".to_owned());
            }
            Symbol::new(text)
        }
        None => Symbol::new(
            options
                .symbol
                .ok_or("no symbol column and no `symbol` option")?,
        ),
    };
    let quantity = match columns.size {
        Some(index) => {
            field(index)
                .filter(|text| !text.is_empty())
                .map_or(Ok(Quantity::zero()), |text| {
                    text.parse::<Decimal>()
                        .map(Quantity::new)
                        .map_err(|_| "size is not a decimal".to_owned())
                })?
        }
        None => Quantity::zero(),
    };
    let parsed_side = match columns.side {
        Some(index) => match field(index).filter(|text| !text.is_empty()) {
            None => None,
            Some(text) => Some(text.parse::<Side>().map_err(|error| error.to_string())?),
        },
        None => None,
    };

    Ok(Tick {
        symbol,
        timestamp: instant,
        price: Price::new(price),
        size: quantity,
        side: parsed_side,
    })
}

#[cfg(test)]
mod tests {
    use std::io::Write as _;

    use super::*;
    use crate::feed::TimestampUnit;

    /// Write `text` to a uniquely named file and read it back.
    fn read(name: &str, text: &str, symbol: Option<&str>) -> Result<Loaded, SourceError> {
        let path = std::env::temp_dir().join(format!(
            "tickdata-csv-{}-{}-{name}.csv",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("a clock after the epoch")
                .as_nanos()
        ));
        let mut file = std::fs::File::create(&path).expect("a writable temp file");
        file.write_all(text.as_bytes()).expect("a written file");
        let options = FileOptions {
            symbol,
            timestamp_unit: TimestampUnit::Millisecond,
        };
        let loaded = load(&path, &options);
        std::fs::remove_file(&path).expect("a removable temp file");
        loaded
    }

    #[test]
    fn the_named_columns_are_read_whatever_their_order() {
        let loaded = read(
            "columns",
            "timestamp,side,price,size,symbol\n2024-01-01T00:00:00Z,sell,100.5,2,ES\n",
            None,
        )
        .expect("a readable file");
        assert_eq!(loaded.skipped, 0);
        assert_eq!(loaded.ticks.len(), 1);
        let tick = &loaded.ticks[0];
        assert_eq!(tick.symbol.as_str(), "ES");
        assert_eq!(tick.price.as_f64(), 100.5);
        assert_eq!(tick.size.as_f64(), 2.0);
        assert_eq!(tick.side, Some(Side::Sell));
    }

    #[test]
    fn the_optional_columns_fall_back() {
        let loaded = read("optional", "time,price\n1704067200000,100\n", Some("ES"))
            .expect("a readable file");
        assert_eq!(loaded.ticks.len(), 1);
        let tick = &loaded.ticks[0];
        assert_eq!(tick.symbol.as_str(), "ES");
        assert_eq!(tick.size, Quantity::zero());
        assert_eq!(tick.side, None);
    }

    #[test]
    fn a_broken_row_is_counted_not_fatal() {
        let loaded = read(
            "broken",
            "timestamp,price,symbol\n2024-01-01T00:00:00Z,100,ES\n2024-01-01T00:00:01Z,\
             not-a-price,ES\n2024-01-01T00:00:02Z,101,ES\n",
            None,
        )
        .expect("a readable file");
        assert_eq!(loaded.ticks.len(), 2);
        assert_eq!(loaded.skipped, 1);
    }

    #[test]
    fn the_alias_list_decides_between_two_timestamp_columns() {
        // `date` is a weaker name than `timestamp`: a file holding both must
        // read the one the list prefers, not whichever the vendor wrote first.
        let loaded = read(
            "aliases",
            "date,timestamp,price,symbol\n2020-05-05,2024-01-01T00:00:00Z,100,ES\n",
            None,
        )
        .expect("a readable file");
        assert_eq!(loaded.ticks.len(), 1, "the timestamp column was not used");
        assert_eq!(
            loaded.ticks[0].timestamp.to_string(),
            "2024-01-01T00:00:00Z"
        );
    }

    #[test]
    fn a_header_without_a_price_is_named() {
        let error = read(
            "header",
            "timestamp,symbol\n2024-01-01T00:00:00Z,ES\n",
            None,
        )
        .expect_err("a header without a price is not tick data");
        assert!(
            error.to_string().contains("no price or timestamp column"),
            "{error}"
        );
    }

    #[test]
    fn a_symbol_column_and_a_symbol_option_must_agree() {
        let loaded = read(
            "disagree",
            "timestamp,price,symbol\n2024-01-01T00:00:00Z,100,ES\n",
            Some("NQ"),
        )
        .expect("a readable file");
        // The file read itself cannot check the option; the merge does.
        assert_eq!(loaded.ticks[0].symbol.as_str(), "ES");
    }
}
