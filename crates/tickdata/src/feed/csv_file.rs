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

use rayon::prelude::*;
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

/// Smallest file worth splitting: below this the parse is not the cost.
const PAR_CSV_MIN_BYTES: usize = 1 << 20;
/// Largest file the chunked reader will hold in memory.
const PAR_CSV_MAX_BYTES: usize = 512 << 20;
/// Smallest chunk worth a worker.
const PAR_CSV_MIN_CHUNK: usize = 1 << 16;

/// Read one CSV file.
pub(super) fn load(path: &Path, options: &FileOptions<'_>) -> Result<Loaded, SourceError> {
    if let Some(loaded) = load_chunked(path, options)? {
        return Ok(loaded);
    }
    load_streaming(path, options)
}

/// Stream one CSV file, the path every file a chunk cannot split takes.
fn load_streaming(path: &Path, options: &FileOptions<'_>) -> Result<Loaded, SourceError> {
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
        return Err(missing_columns(path, &headers));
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

/// Parse a large quote-free file in line-aligned chunks across the pool.
///
/// `None` means not eligible; the caller streams instead.  A split inside a
/// quoted field could cut a row in half, so a file containing a double quote
/// stays on the streaming path, and so does a file too small to amortize the
/// workers or too large to hold in memory.
fn load_chunked(path: &Path, options: &FileOptions<'_>) -> Result<Option<Loaded>, SourceError> {
    load_chunked_over(path, options, PAR_CSV_MIN_BYTES)
}

/// [`load_chunked`] with an explicit size floor, so a test can force the split.
fn load_chunked_over(
    path: &Path,
    options: &FileOptions<'_>,
    min_bytes: usize,
) -> Result<Option<Loaded>, SourceError> {
    let len = match std::fs::metadata(path) {
        Ok(metadata) => usize::try_from(metadata.len()).unwrap_or(usize::MAX),
        Err(_) => return Ok(None),
    };
    if len < min_bytes || len > PAR_CSV_MAX_BYTES {
        return Ok(None);
    }
    if contains_byte(path, b'"') {
        return Ok(None);
    }
    let Ok(bytes) = std::fs::read(path) else {
        return Ok(None);
    };
    if bytes.contains(&b'"') {
        // The file changed between the scan and the read; stream it instead.
        return Ok(None);
    }
    let Some(header_end) = bytes.iter().position(|byte| *byte == b'\n') else {
        return Ok(None);
    };
    let headers = csv::ReaderBuilder::new()
        .has_headers(true)
        .flexible(true)
        .from_reader(&bytes[..header_end])
        .headers()
        .map_err(|error| SourceError::file(path.display(), error.to_string()))?
        .clone();
    let Some(columns) = Columns::of(&headers) else {
        return Err(missing_columns(path, &headers));
    };

    let body = &bytes[header_end + 1..];
    let mut ranges = Vec::new();
    let mut start = 0usize;
    let mut line = 2usize;
    while start < body.len() {
        let mut end = start.saturating_add(PAR_CSV_MIN_CHUNK).min(body.len());
        if end < body.len() {
            if let Some(newline) = body[end..].iter().position(|byte| *byte == b'\n') {
                end += newline + 1;
            } else {
                end = body.len();
            }
        }
        ranges.push((start, end, line));
        #[allow(
            clippy::naive_bytecount,
            reason = "one pass over the chunk, and no bytecount dependency for it"
        )]
        let newlines = body[start..end]
            .iter()
            .filter(|byte| **byte == b'\n')
            .count();
        line += newlines;
        start = end;
    }

    let parts: Vec<(Vec<Tick>, u64)> = ranges
        .par_iter()
        .map(|&(start, end, line)| parse_chunk(&body[start..end], path, &columns, options, line))
        .collect();
    let mut loaded = Loaded {
        ticks: Vec::new(),
        skipped: 0,
    };
    for (ticks, skipped) in parts {
        loaded.ticks.extend(ticks);
        loaded.skipped += skipped;
    }
    Ok(Some(loaded))
}

/// Whether `path` contains `needle`, read in bounded windows.
///
/// A large quoted file must not be loaded whole just to learn that a split
/// would cut a field in half, so the scan runs before the read.
fn contains_byte(path: &Path, needle: u8) -> bool {
    use std::io::Read as _;

    let Ok(mut file) = File::open(path) else {
        return true;
    };
    let mut buffer = vec![0u8; 64 * 1024];
    loop {
        match file.read(&mut buffer) {
            Ok(0) => return false,
            Ok(read) => {
                if buffer[..read].contains(&needle) {
                    return true;
                }
            }
            Err(_) => return true,
        }
    }
}

/// Parse one line-aligned body chunk that carries no header.
fn parse_chunk(
    text: &[u8],
    path: &Path,
    columns: &Columns,
    options: &FileOptions<'_>,
    first_line: usize,
) -> (Vec<Tick>, u64) {
    let mut reader = csv::ReaderBuilder::new()
        .has_headers(false)
        .flexible(true)
        .from_reader(text);
    let mut ticks = Vec::new();
    let mut skipped = 0u64;
    for (index, record) in reader.records().enumerate() {
        let record = match record {
            Ok(record) => record,
            Err(error) => {
                warn!("{}: line {}: {error}", path.display(), first_line + index);
                skipped += 1;
                continue;
            }
        };
        match row(&record, columns, options) {
            Ok(tick) => ticks.push(tick),
            Err(reason) => {
                warn!("{}: line {}: {reason}", path.display(), first_line + index);
                skipped += 1;
            }
        }
    }
    (ticks, skipped)
}

/// The error for a header that names no price or timestamp column.
fn missing_columns(path: &Path, headers: &csv::StringRecord) -> SourceError {
    SourceError::file(
        path.display(),
        format!(
            "no price or timestamp column in header {headers:?}; expected price,timestamp and \
             optionally symbol,size,side"
        ),
    )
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
        options.timestamp_unit_explicit,
    )
    .ok_or("timestamp is not RFC 3339 or an integer in the configured unit")?;
    let symbol = match columns.symbol {
        Some(index) => {
            let text = field(index).ok_or("missing symbol")?;
            if text.is_empty() {
                return Err("symbol is empty".to_owned());
            }
            Symbol::new(text).map_err(|error| error.to_string())?
        }
        None => Symbol::new(
            options
                .symbol
                .ok_or("no symbol column and no `symbol` option")?,
        )
        .map_err(|error| error.to_string())?,
    };
    let quantity = match columns.size {
        Some(index) => {
            field(index)
                .filter(|text| !text.is_empty())
                .map_or(Ok(Quantity::zero()), |text| {
                    text.parse::<Decimal>()
                        .map_err(|_| "size is not a decimal".to_owned())
                        .and_then(|quantity| {
                            Quantity::new(quantity).map_err(|error| error.to_string())
                        })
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
        price: Price::new(price).map_err(|error| error.to_string())?,
        size: quantity,
        side: parsed_side,
    })
}

#[cfg(test)]
mod tests {
    use std::{fmt::Write as _, io::Write as _};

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
            timestamp_unit_explicit: true,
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

    #[test]
    fn bid_and_ask_are_the_same_sides_as_sell_and_buy() {
        let loaded = read(
            "sides",
            "timestamp,price,symbol,side\n2024-01-01T00:00:00Z,100,ES,Bid\n2024-01-01T00:00:01Z,\
             101,ES,Ask\n",
            None,
        )
        .expect("a readable file");
        assert_eq!(loaded.skipped, 0);
        assert_eq!(loaded.ticks[0].side, Some(Side::Buy));
        assert_eq!(loaded.ticks[1].side, Some(Side::Sell));
    }

    #[test]
    fn a_non_positive_price_or_negative_size_is_skipped() {
        let loaded = read(
            "values",
            "timestamp,price,size,symbol\n2024-01-01T00:00:00Z,-1,1,ES\n2024-01-01T00:00:01Z,100,\
             -2,ES\n2024-01-01T00:00:02Z,0,1,ES\n2024-01-01T00:00:03Z,101,0,ES\n",
            None,
        )
        .expect("a readable file");
        assert_eq!(loaded.ticks.len(), 1);
        assert_eq!(loaded.ticks[0].size, Quantity::zero());
        assert_eq!(loaded.skipped, 3);
    }

    #[test]
    fn a_large_quote_free_file_is_split_in_order() {
        let mut csv = String::from("timestamp,price,symbol\n");
        for row in 0..4_000_u64 {
            let nanos = 1_704_067_200_000_000_000 + row * 1_000_000_000;
            writeln!(csv, "{nanos},{},ES", 100 + row % 7).expect("writing to a String never fails");
        }
        let path = std::env::temp_dir().join(format!(
            "tickdata-csv-chunked-{}-{}.csv",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("a clock after the epoch")
                .as_nanos()
        ));
        std::fs::write(&path, &csv).expect("a written file");
        let options = FileOptions {
            symbol: None,
            timestamp_unit: TimestampUnit::Nanosecond,
            timestamp_unit_explicit: false,
        };
        let loaded = load_chunked_over(&path, &options, 1)
            .expect("a readable file")
            .expect("the file is eligible for chunking");
        let streamed = load_streaming(&path, &options).expect("a readable file");
        std::fs::remove_file(&path).expect("a removable temp file");

        assert_eq!(loaded.ticks.len(), 4_000);
        assert_eq!(loaded.skipped, 0);
        assert_eq!(loaded.ticks, streamed.ticks);
        assert_eq!(loaded.skipped, streamed.skipped);
        assert!(
            loaded
                .ticks
                .windows(2)
                .all(|pair| pair[0].timestamp <= pair[1].timestamp),
            "chunks must concatenate in file order"
        );
    }

    #[test]
    fn a_quoted_file_stays_on_the_streaming_path() {
        let csv = "timestamp,price,note\n2024-01-01T00:00:00Z,100,\"a, b\"\n";
        let path = std::env::temp_dir().join(format!(
            "tickdata-csv-quoted-{}-{}.csv",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("a clock after the epoch")
                .as_nanos()
        ));
        std::fs::write(&path, csv).expect("a written file");
        let options = FileOptions {
            symbol: Some("ES"),
            timestamp_unit: TimestampUnit::Nanosecond,
            timestamp_unit_explicit: false,
        };
        assert!(
            load_chunked_over(&path, &options, 1)
                .expect("a readable header")
                .is_none(),
            "a quoted field must not be split"
        );
        std::fs::remove_file(&path).expect("a removable temp file");
    }
}
