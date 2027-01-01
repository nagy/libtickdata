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
//! `symbol` option.  A `size` and a `side` column are read and dropped: a tick is
//! the instant and the price, and bar volume is zero.  A timestamp is RFC 3339 or
//! a bare integer in the configured unit.

use std::{fs::File, io::BufReader, path::Path};

use rayon::prelude::*;
use rust_decimal::Decimal;
use tracing::warn;

use super::{
    FileOptions, Loaded, PRICE_COLUMNS, RowProblem, SYMBOL_COLUMNS, TIMESTAMP_COLUMNS,
    fold_row_symbol, symbol_mismatch, timestamp,
};
use crate::{
    source::SourceError,
    tick::{Price, Symbol},
};

/// Where one field sits in a record.
struct Columns {
    timestamp: usize,
    price: usize,
    symbol: Option<usize>,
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
        })
    }
}

/// Smallest file worth splitting: below this the parse is not the cost.
const PAR_CSV_MIN_BYTES: usize = 1 << 20;
/// Largest file the chunked reader will hold in memory.
const PAR_CSV_MAX_BYTES: usize = 512 << 20;
/// Smallest chunk worth a worker.
const PAR_CSV_MIN_CHUNK: usize = 1 << 16;

/// Check the header and that at least one data record exists.
pub(super) fn probe(path: &Path, options: &FileOptions<'_>) -> Result<(), SourceError> {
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
    file_symbol(path, &columns, options)?;
    if reader.records().next().is_none() {
        return Err(super::no_tick_error(path, 0));
    }
    Ok(())
}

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
    let mut symbol = file_symbol(path, &columns, options)?;

    let mut rows = Vec::new();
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
        match row(&record, &columns, &mut symbol, options) {
            Ok(parsed) => rows.push(parsed),
            Err(RowProblem::Skip(reason)) => {
                warn!("{}: line {}: {reason}", path.display(), index + 2);
                skipped += 1;
            }
            Err(RowProblem::OtherSymbol(found)) => {
                return Err(symbol_mismatch(path, symbol.as_ref(), &found));
            }
        }
    }
    Ok(Loaded {
        rows,
        symbol,
        skipped,
    })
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
    let symbol = file_symbol(path, &columns, options)?;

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

    let parts: Vec<Result<Loaded, SourceError>> = ranges
        .par_iter()
        .map(|&(start, end, line)| {
            parse_chunk(
                &body[start..end],
                path,
                &columns,
                options,
                symbol.clone(),
                line,
            )
        })
        .collect();
    let mut loaded = Loaded {
        rows: Vec::new(),
        symbol,
        skipped: 0,
    };
    for part in parts {
        let part = part?;
        // The chunks were split by line, so one instrument is still the file's
        // rule: a chunk that names another instrument fails the read.
        if let Some(found) = &part.symbol
            && loaded.symbol.as_ref() != Some(found)
        {
            if loaded.symbol.is_none() {
                loaded.symbol = Some(found.clone());
            } else {
                return Err(symbol_mismatch(
                    path,
                    loaded.symbol.as_ref(),
                    found.as_str(),
                ));
            }
        }
        loaded.rows.extend(part.rows);
        loaded.skipped += part.skipped;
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
    mut symbol: Option<Symbol>,
    first_line: usize,
) -> Result<Loaded, SourceError> {
    let mut reader = csv::ReaderBuilder::new()
        .has_headers(false)
        .flexible(true)
        .from_reader(text);
    let mut rows = Vec::new();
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
        match row(&record, columns, &mut symbol, options) {
            Ok(parsed) => rows.push(parsed),
            Err(RowProblem::Skip(reason)) => {
                warn!("{}: line {}: {reason}", path.display(), first_line + index);
                skipped += 1;
            }
            Err(RowProblem::OtherSymbol(found)) => {
                return Err(symbol_mismatch(path, symbol.as_ref(), &found));
            }
        }
    }
    Ok(Loaded {
        rows,
        symbol,
        skipped,
    })
}

/// The instrument this file's rows belong to before the first row is read.
///
/// The `symbol` option names it outright; a file with neither a symbol column
/// nor the option has no instrument to read, which names the file.
fn file_symbol(
    path: &Path,
    columns: &Columns,
    options: &FileOptions<'_>,
) -> Result<Option<Symbol>, SourceError> {
    let Some(text) = options.symbol else {
        return if columns.symbol.is_some() {
            Ok(None)
        } else {
            Err(SourceError::file(
                path.display(),
                "no symbol column and no `symbol` option",
            ))
        };
    };
    Symbol::new(text)
        .map(Some)
        .map_err(|error| SourceError::invalid_option("symbol", error.to_string()))
}

/// The error for a header that names no price or timestamp column.
fn missing_columns(path: &Path, headers: &csv::StringRecord) -> SourceError {
    SourceError::file(
        path.display(),
        format!(
            "no price or timestamp column in header {headers:?}; expected price,timestamp and \
             optionally symbol"
        ),
    )
}

/// One record as `(nanoseconds, price)`, or why it is not a tick.
fn row(
    record: &csv::StringRecord,
    columns: &Columns,
    symbol: &mut Option<Symbol>,
    options: &FileOptions<'_>,
) -> Result<(i64, Decimal), RowProblem> {
    let field = |index: usize| record.get(index).map(str::trim);

    let price: Decimal = field(columns.price)
        .ok_or_else(|| RowProblem::Skip("missing price".to_owned()))?
        .parse()
        .map_err(|_| RowProblem::Skip("price is not a decimal".to_owned()))?;
    let price = Price::new(price).map_err(|error| RowProblem::Skip(error.to_string()))?;
    let instant = timestamp(
        field(columns.timestamp).ok_or_else(|| RowProblem::Skip("missing timestamp".to_owned()))?,
        options.timestamp_unit,
        options.timestamp_unit_explicit,
    )
    .ok_or_else(|| {
        RowProblem::Skip(
            "timestamp is not RFC 3339 or an integer in the configured unit".to_owned(),
        )
    })?;
    if let Some(index) = columns.symbol {
        let text = field(index).ok_or_else(|| RowProblem::Skip("missing symbol".to_owned()))?;
        fold_row_symbol(symbol, text)?;
    }
    Ok((
        instant
            .as_nanosecond()
            .try_into()
            .map_err(|_| RowProblem::Skip("timestamp is out of range".to_owned()))?,
        price.value(),
    ))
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
        assert_eq!(loaded.rows.len(), 1);
        assert_eq!(loaded.symbol.as_ref().map(Symbol::as_str), Some("ES"));
        assert_eq!(loaded.rows[0].1, "100.5".parse::<Decimal>().unwrap());
    }

    #[test]
    fn the_optional_columns_fall_back() {
        let loaded = read("optional", "time,price\n1704067200000,100\n", Some("ES"))
            .expect("a readable file");
        assert_eq!(loaded.rows.len(), 1);
        assert_eq!(loaded.symbol.as_ref().map(Symbol::as_str), Some("ES"));
        assert_eq!(loaded.rows[0].0, 1_704_067_200_000_000_000);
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
        assert_eq!(loaded.rows.len(), 2);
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
        assert_eq!(loaded.rows.len(), 1, "the timestamp column was not used");
        assert_eq!(loaded.rows[0].0, 1_704_067_200_000_000_000);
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
        let error = read(
            "symbol-agrees",
            "timestamp,price,symbol\n2024-01-01T00:00:00Z,100,ES\n",
            Some("NQ"),
        )
        .expect_err("one file holds one instrument");
        assert!(error.to_string().contains("does not match"), "{error}");
    }

    #[test]
    fn a_non_positive_price_is_skipped() {
        let loaded = read(
            "positive",
            "timestamp,price\n2024-01-01T00:00:00Z,0\n2024-01-01T00:00:01Z,100\n",
            Some("ES"),
        )
        .expect("a readable file");
        assert_eq!(loaded.rows.len(), 1);
        assert_eq!(loaded.skipped, 1);
    }

    #[test]
    fn a_large_quote_free_file_reads_the_same_chunked_or_streamed() {
        let mut text = String::from("timestamp,price,symbol\n");
        for second in 0..5_000 {
            writeln!(
                text,
                "2024-01-01T00:00:{:02}Z,{},ES",
                second % 60,
                100 + second % 7
            )
            .expect("a written line");
        }
        let path = std::env::temp_dir().join(format!(
            "tickdata-csv-chunked-{}-{}.csv",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("a clock after the epoch")
                .as_nanos()
        ));
        std::fs::write(&path, &text).expect("a written file");
        let options = FileOptions {
            symbol: None,
            timestamp_unit: TimestampUnit::Nanosecond,
            timestamp_unit_explicit: true,
        };
        let streaming = load_streaming(&path, &options).expect("a readable file");
        let chunked = load_chunked_over(&path, &options, 1)
            .expect("a readable file")
            .expect("a file worth splitting");
        std::fs::remove_file(&path).expect("a removable temp file");

        // The split is line-aligned, so the chunks in order are the file in
        // order: same rows, same symbol, same count.
        assert_eq!(chunked.rows, streaming.rows);
        assert_eq!(chunked.skipped, streaming.skipped);
        assert_eq!(chunked.symbol.as_ref().map(Symbol::as_str), Some("ES"));
        assert_eq!(chunked.rows.len(), 5_000);
    }

    #[test]
    fn a_quoted_file_stays_on_the_streaming_path() {
        let path = std::env::temp_dir().join(format!(
            "tickdata-csv-quoted-{}-{}.csv",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("a clock after the epoch")
                .as_nanos()
        ));
        std::fs::write(
            &path,
            "timestamp,price,symbol,note\n2024-01-01T00:00:00Z,100,ES,\"a, b\"\n",
        )
        .expect("a written file");
        let options = FileOptions {
            symbol: None,
            timestamp_unit: TimestampUnit::Nanosecond,
            timestamp_unit_explicit: true,
        };
        assert!(
            load_chunked_over(&path, &options, 1)
                .expect("a readable file")
                .is_none()
        );
        std::fs::remove_file(&path).expect("a removable temp file");
    }

    #[test]
    fn a_chunked_file_still_rejects_a_second_symbol() {
        let mut text = String::from("timestamp,price,symbol\n");
        for second in 0..5_000 {
            writeln!(
                text,
                "2024-01-01T00:00:{:02}Z,100,{}",
                second % 60,
                if second == 4_999 { "NQ" } else { "ES" }
            )
            .expect("a written line");
        }
        let path = std::env::temp_dir().join(format!(
            "tickdata-csv-second-symbol-{}-{}.csv",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("a clock after the epoch")
                .as_nanos()
        ));
        std::fs::write(&path, &text).expect("a written file");
        let options = FileOptions {
            symbol: None,
            timestamp_unit: TimestampUnit::Nanosecond,
            timestamp_unit_explicit: true,
        };
        let error =
            load_chunked_over(&path, &options, 1).expect_err("two instruments are not one file");
        std::fs::remove_file(&path).expect("a removable temp file");
        assert!(error.to_string().contains("does not match"), "{error}");
    }

    #[test]
    fn a_size_and_a_side_column_reach_no_tick() {
        // Both columns are read and dropped: a tick carries the instant and the
        // price, so a size a vendor spelled oddly is not a malformed tick.
        let loaded = read(
            "size-ignored",
            "timestamp,price,size,side\n2024-01-01T00:00:00Z,100,not-a-number,sideways\n",
            Some("ES"),
        )
        .expect("a readable file");
        assert_eq!(loaded.rows.len(), 1);
        assert_eq!(loaded.skipped, 0);
    }
}
