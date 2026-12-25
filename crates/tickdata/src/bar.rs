//! OHLCV bars: the bar type and the tick-to-bar aggregation.
//!
//! Both ticks and bars carry [`Decimal`] values, so a parsed price keeps every
//! digit it was read with.  [`crate::tick::TICK_SCALE_DP`] is the one lossy
//! bridge, used only by sources that compute in `f64` (the demo feed, test
//! data).
//!
//! Aggregation is associative over aligned buckets: open is the first tick's
//! price, close the last, high and low the extremes, volume and tick count the
//! sums.  That is what lets [`aggregate_bars`] build a larger timeframe from
//! smaller ones and still match [`aggregate`] over the same ticks, value for
//! value.
//!
//! Buckets follow the timeframe's own anchor — the Unix epoch for seconds
//! through days, the first Monday after it for weeks — through
//! [`Timeframe::bucket_start`], and a bar's edges are snapped to them.  Buckets
//! with no ticks are dropped: the series carries bars, not a flat placeholder
//! for an hour the market was shut.

use rayon::prelude::*;
use rust_decimal::Decimal;

use crate::{
    source::SourceError,
    tick::{Price, Quantity, Symbol, Tick, Timestamp},
    tick_column::TickColumns,
    timeframe::{Timeframe, bar_nanos},
};

/// Decimal places every bar value is rescaled to, when it has fewer.
///
/// Rescaling only ever adds digits, so this never rounds.  One uniform minimum
/// scale is what lets the cache store each column at one scale.
pub const BAR_SCALE_DP: u32 = 5;

/// Minimum tick count before the parallel bucket-chunked path kicks in.
///
/// Below this the sequential aggregator avoids thread-pool overhead.
const PAR_AGGREGATE_MIN_TICKS: usize = 1 << 16;

/// Ticks could not be turned into bars.
#[derive(Debug, derive_more::Display, derive_more::Error)]
pub enum BarError {
    /// The tick source reported a failure.
    #[display("tick source failed")]
    Source(SourceError),

    /// A tick's timestamp does not fit a nanosecond bar.
    #[display("tick timestamp {nanos} ns does not fit a bar")]
    Timestamp {
        /// The timestamp in nanoseconds.
        nanos: i128,
    },

    /// The timeframe has no duration, so it cannot bucket anything.
    #[display("the timeframe has no duration")]
    InvalidTimeframe,

    /// A tick's price does not fit the series' columns, or the rows name two
    /// instruments.
    #[display("{_0}")]
    Columns(crate::tick_column::ColumnError),

    /// The summed volume of one bucket leaves the decimal range.
    #[display("a bucket's volume overflows a decimal")]
    Volume,

    /// Bars of two instruments would have merged into one series.
    #[display("cannot merge bars of {found} into a {expected} series")]
    MixedSymbols {
        /// The series' symbol.
        expected: String,
        /// The bar's symbol.
        found: String,
    },
}

/// A price or a row set the columns could not hold.
impl From<crate::tick_column::ColumnError> for BarError {
    fn from(error: crate::tick_column::ColumnError) -> Self {
        Self::Columns(error)
    }
}

/// The tick source reported a failure.
impl From<SourceError> for BarError {
    fn from(error: SourceError) -> Self {
        Self::Source(error)
    }
}

/// One OHLCV bucket: the bar a series is made of.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct OhlcvBar {
    /// Instrument.
    pub symbol: Symbol,
    /// Opening price.
    pub open: Price,
    /// Highest price.
    pub high: Price,
    /// Lowest price.
    pub low: Price,
    /// Closing price.
    pub close: Price,
    /// Traded quantity.
    pub volume: Quantity,
    /// Bucket start.
    pub ts_open: Timestamp,
    /// Bucket end: the start of the next bucket, not the last tick's time.
    pub ts_close: Timestamp,
    /// Ticks the bar was built from.
    pub tick_count: u64,
}

impl OhlcvBar {
    /// Whether the bar closed higher than it opened.
    #[must_use]
    pub fn is_green(&self) -> bool {
        self.close > self.open
    }

    /// Whether the bar closed lower than it opened.
    #[must_use]
    pub fn is_red(&self) -> bool {
        self.close < self.open
    }
}

/// Aggregate a tick stream into OHLCV bars.
///
/// Ticks must arrive in ascending timestamp order; a tick that lands in a
/// bucket already closed is late and is dropped.  One series holds one
/// instrument: a second symbol is an error.
///
/// Buckets that received no tick are dropped, timestamps are snapped to the
/// bucket edges, and every value is rescaled to at least [`BAR_SCALE_DP`].
/// Volume is zero: a tick carries no size.
///
/// The stream becomes [`TickColumns`](crate::tick_column::TickColumns) and goes
/// through the one kernel, [`aggregate_columns`], which is parallel for large
/// series.  A caller that holds columns skips this collect.
///
/// # Errors
///
/// Returns [`BarError::Source`] when the stream fails,
/// [`BarError::MixedSymbols`] for a second instrument, [`BarError::Timestamp`]
/// for an instant outside the bar range, [`BarError::InvalidTimeframe`] for a
/// zero-length timeframe, and [`BarError::Columns`] for a price the columns
/// cannot hold.
///
/// # Examples
///
/// ```
/// use tickdata::{Price, Symbol, Tick, Timeframe, Timestamp, aggregate};
///
/// let tick = |second: i64, price: &str| {
///     Ok(Tick::new(
///         Symbol::new("BTCUSD").expect("a valid symbol"),
///         Timestamp::from_second(second).expect("a second inside the jiff range"),
///         Price::new(price.parse().expect("a decimal")).expect("a positive price"),
///     ))
/// };
/// let ticks = [tick(0, "98000.5"), tick(30, "98100.25"), tick(61, "98200")];
/// let bars = aggregate(ticks, Timeframe::Minutes(1))?;
///
/// // Ticks at 0 s and 30 s fall in minute 0; 61 s opens minute 1.
/// assert_eq!(bars.len(), 2);
/// assert_eq!(bars[0].close.as_f64(), 98_100.25);
/// assert_eq!(bars[1].open.as_f64(), 98_200.0);
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
pub fn aggregate(
    ticks: impl IntoIterator<Item = Result<Tick, SourceError>>,
    timeframe: Timeframe,
) -> Result<Vec<OhlcvBar>, BarError> {
    let mut collected = Vec::new();
    for tick in ticks {
        collected.push(tick?);
    }
    aggregate_slice(&collected, timeframe)
}

/// Aggregate already-parsed ticks into OHLCV bars.
///
/// The row-shaped seam: the ticks become columns and the columns go through
/// [`aggregate_columns`].  Prefer [`aggregate_columns`] when the series is
/// already columns; this one pays for the conversion.
///
/// # Errors
///
/// The same failures as [`aggregate`], minus the source.
///
/// # Examples
///
/// ```
/// use tickdata::{Price, Symbol, Tick, Timeframe, Timestamp, aggregate_slice};
///
/// let tick = |second: i64, price: &str| {
///     Tick::new(
///         Symbol::new("ES").expect("a valid symbol"),
///         Timestamp::from_second(second).expect("a second inside the jiff range"),
///         Price::new(price.parse().expect("a decimal")).expect("a positive price"),
///     )
/// };
/// let ticks = [tick(0, "100"), tick(90, "101")];
/// let bars = aggregate_slice(&ticks, Timeframe::Minutes(5))?;
///
/// assert_eq!(bars.len(), 1);
/// assert_eq!(bars[0].tick_count, 2);
/// assert_eq!(bars[0].volume.as_f64(), 0.0);
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
pub fn aggregate_slice(ticks: &[Tick], timeframe: Timeframe) -> Result<Vec<OhlcvBar>, BarError> {
    let columns = TickColumns::from_ticks(ticks.iter().cloned()).map_err(BarError::Columns)?;
    aggregate_columns(columns.as_slice(), timeframe)
}

/// Aggregate tick columns into OHLCV bars: the one kernel.
///
/// The columns are timestamp-ordered and carry one price scale and one
/// instrument, so a bucket is opened by its first tick and closed by the first
/// tick of a later bucket.  Buckets with no tick produce no bar, and every bar
/// value is rescaled to at least [`BAR_SCALE_DP`].
///
/// Large series aggregate in parallel at bucket boundaries, which produces the
/// same bars as the sequential pass.
///
/// # Errors
///
/// [`BarError::Timestamp`] for an instant outside the bar range and
/// [`BarError::InvalidTimeframe`] for a zero-length timeframe.
///
/// # Examples
///
/// ```
/// use tickdata::{Price, Symbol, TickColumns, Timeframe, aggregate_columns};
///
/// let columns = TickColumns::from_rows(
///     [
///         (0, "100".parse().expect("a decimal")),
///         (61_000_000_000, "101".parse().expect("a decimal")),
///     ],
///     Some(Symbol::new("ES").expect("a valid symbol")),
/// )?;
/// let bars = aggregate_columns(columns.as_slice(), Timeframe::Minutes(1))?;
///
/// assert_eq!(bars.len(), 2);
/// assert_eq!(bars[1].open.as_f64(), 101.0);
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
pub fn aggregate_columns(
    ticks: crate::tick_column::TickSlice<'_>,
    timeframe: Timeframe,
) -> Result<Vec<OhlcvBar>, BarError> {
    let length = timeframe.to_nanos().ok_or(BarError::InvalidTimeframe)?;
    if ticks.is_empty() {
        return Ok(Vec::new());
    }
    let Some(symbol) = ticks.symbol() else {
        return Err(BarError::Columns(crate::tick_column::ColumnError::NoSymbol));
    };
    if ticks.len() < PAR_AGGREGATE_MIN_TICKS {
        return finish(aggregate_span(ticks, timeframe, length, symbol), timeframe);
    }
    // Span boundaries: whole timeframe buckets, packed so every span covers at
    // least `PAR_AGGREGATE_MIN_TICKS` ticks — one span per bucket would mean
    // hundreds of thousands of tiny chunks at M1 (rayon overhead swamping the
    // work).  Walk bucket edges with a binary search per span — O(spans · log n).
    let mut cuts: Vec<usize> = Vec::new();
    let mut start = 0usize;
    while ticks.len() - start > PAR_AGGREGATE_MIN_TICKS {
        let probe = start + PAR_AGGREGATE_MIN_TICKS;
        let bucket_end = timeframe
            .bucket_start(i128::from(ticks.timestamp(probe)))
            .and_then(|start| i64::checked_add(start, length))
            .ok_or(BarError::InvalidTimeframe)?;
        // Search the tail, not the whole slice: an absolute search assumes the
        // whole series is sorted, and a caller that handed unsorted columns
        // would make this loop stand still or cut backwards.
        let end = probe + ticks.range(probe, ticks.len()).partition_point(bucket_end);
        cuts.push(end);
        start = end;
    }
    cuts.push(ticks.len());

    let mut spans: Vec<(usize, usize)> = Vec::with_capacity(cuts.len());
    let mut previous = 0usize;
    for end in cuts {
        spans.push((previous, end));
        previous = end;
    }
    let parts: Vec<Vec<OhlcvBar>> = spans
        .into_par_iter()
        .map(|(from, to)| aggregate_span(ticks.range(from, to), timeframe, length, symbol))
        .collect();
    let bars: Vec<OhlcvBar> = parts.into_iter().flatten().collect();
    finish(bars, timeframe)
}

/// Aggregate OHLCV bars into bars of a larger timeframe.
///
/// Every input bar is assigned to the timeframe bucket containing its `ts_open`
/// (the timeframe's own anchor, the same rule the tick aggregator uses), and the
/// bars sharing a bucket merge into one: first bar's open, last bar's close, max
/// high, min low, summed volume and tick count, timestamps snapped to the bucket
/// edges.
///
/// Input bars must be sorted ascending by `ts_open` and share one symbol.
///
/// # Errors
///
/// Returns [`BarError::MixedSymbols`] when two instruments appear,
/// [`BarError::Timestamp`] for a bar edge outside the bar range, and
/// [`BarError::InvalidTimeframe`] for a zero-length timeframe.
///
/// # Examples
///
/// ```
/// use tickdata::{Price, Symbol, Tick, Timeframe, Timestamp, aggregate_bars, aggregate_slice};
///
/// let tick = |second: i64, price: &str| {
///     Tick::new(
///         Symbol::new("ES").expect("a valid symbol"),
///         Timestamp::from_second(second).expect("a second inside the jiff range"),
///         Price::new(price.parse().expect("a decimal")).expect("a positive price"),
///     )
/// };
/// let ticks = [tick(0, "100"), tick(60, "101"), tick(120, "99")];
/// let minutes = aggregate_slice(&ticks, Timeframe::Minutes(1))?;
/// let bars = aggregate_bars(minutes, Timeframe::Minutes(2))?;
///
/// assert_eq!(bars.len(), 2);
/// assert_eq!(bars[0].open.as_f64(), 100.0);
/// assert_eq!(bars[0].close.as_f64(), 101.0);
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
pub fn aggregate_bars(
    bars: impl IntoIterator<Item = OhlcvBar>,
    timeframe: Timeframe,
) -> Result<Vec<OhlcvBar>, BarError> {
    let length = timeframe.to_nanos().ok_or(BarError::InvalidTimeframe)?;
    let mut out: Vec<OhlcvBar> = Vec::new();
    let mut symbol: Option<Symbol> = None;
    for bar in bars {
        match &symbol {
            Some(expected) if *expected != bar.symbol => {
                return Err(BarError::MixedSymbols {
                    expected: expected.as_str().to_owned(),
                    found: bar.symbol.as_str().to_owned(),
                });
            }
            Some(_) => {}
            None => symbol = Some(bar.symbol.clone()),
        }
        let start = bucket_of(timeframe, &bar)?;
        match out.last_mut() {
            Some(last) if bar_nanos(last.ts_open) == Some(start) => merge(last, &bar)?,
            _ => {
                let end = start
                    .checked_add(length)
                    .ok_or(BarError::InvalidTimeframe)?;
                out.push(OhlcvBar {
                    symbol: bar.symbol.clone(),
                    open: bar.open,
                    high: bar.high,
                    low: bar.low,
                    close: bar.close,
                    volume: bar.volume,
                    ts_open: instant_of(start)?,
                    ts_close: instant_of(end)?,
                    tick_count: bar.tick_count,
                });
            }
        }
    }
    for bar in &mut out {
        normalize_bar(bar);
    }
    Ok(out)
}

/// One bar being folded from the ticks of its bucket.
#[derive(Clone, Copy)]
struct OpenSpan {
    start: i64,
    end: i64,
    open: i64,
    high: i64,
    low: i64,
    close: i64,
    tick_count: u64,
    ts_open: Timestamp,
    ts_close: Timestamp,
}

/// The price a positive mantissa names at the series scale.
pub(crate) fn price_of_mantissa(mantissa: i64, scale: u32) -> Price {
    let decimal = Decimal::try_from_i128_with_scale(i128::from(mantissa), scale)
        .expect("a positive tick mantissa fits a decimal");
    Price::new(decimal.normalize()).expect("a positive tick mantissa is a price")
}

/// Emit one finished span bar.
fn push_span(bars: &mut Vec<OhlcvBar>, span: OpenSpan, scale: u32, symbol: &Symbol) {
    bars.push(OhlcvBar {
        symbol: symbol.clone(),
        open: price_of_mantissa(span.open, scale),
        high: price_of_mantissa(span.high, scale),
        low: price_of_mantissa(span.low, scale),
        close: price_of_mantissa(span.close, scale),
        volume: Quantity::zero(),
        ts_open: span.ts_open,
        ts_close: span.ts_close,
        tick_count: span.tick_count,
    });
}

/// One contiguous, whole-bucket-aligned tick range folded into bars.
///
/// A tick that lands in a bucket already closed is late and is dropped.
fn aggregate_span(
    ticks: crate::tick_column::TickSlice<'_>,
    timeframe: Timeframe,
    length: i64,
    symbol: &Symbol,
) -> Vec<OhlcvBar> {
    let scale = ticks.price_scale();
    if scale > Decimal::MAX_SCALE {
        return Vec::new();
    }
    let mut bars: Vec<OhlcvBar> = Vec::new();
    let mut open: Option<OpenSpan> = None;
    for index in 0..ticks.len() {
        let nanos = ticks.timestamp(index);
        let mantissa = ticks.mantissa(index);
        if let Some(current) = &mut open {
            if nanos < current.start {
                continue;
            }
            if nanos < current.end {
                if mantissa <= 0 {
                    continue;
                }
                current.high = current.high.max(mantissa);
                current.low = current.low.min(mantissa);
                current.close = mantissa;
                current.tick_count += 1;
                continue;
            }
        }
        let Some(start) = timeframe.bucket_start(i128::from(nanos)) else {
            continue;
        };
        let Some(end) = start.checked_add(length) else {
            continue;
        };
        if mantissa <= 0 {
            continue;
        }
        if let Some(current) = &open {
            if start < current.start {
                continue;
            }
            if start == current.start {
                let current = open.as_mut().expect("open span exists");
                current.high = current.high.max(mantissa);
                current.low = current.low.min(mantissa);
                current.close = mantissa;
                current.tick_count += 1;
                continue;
            }
        }
        let (Ok(ts_open), Ok(ts_close)) = (instant_of(start), instant_of(end)) else {
            continue;
        };
        if let Some(previous) = open.take() {
            push_span(&mut bars, previous, scale, symbol);
        }
        open = Some(OpenSpan {
            start,
            end,
            open: mantissa,
            high: mantissa,
            low: mantissa,
            close: mantissa,
            tick_count: 1,
            ts_open,
            ts_close,
        });
    }
    if let Some(last) = open {
        push_span(&mut bars, last, scale, symbol);
    }
    bars
}

/// A bucket start as an instant.
fn instant_of(nanos: i64) -> Result<Timestamp, BarError> {
    Timestamp::from_nanosecond(i128::from(nanos)).map_err(|_| BarError::Timestamp {
        nanos: i128::from(nanos),
    })
}

/// The bucket a bar's own `ts_open` names.
fn bucket_of(timeframe: Timeframe, bar: &OhlcvBar) -> Result<i64, BarError> {
    let nanos = bar.ts_open.as_nanosecond();
    timeframe
        .bucket_start(nanos)
        .ok_or(BarError::Timestamp { nanos })
}

/// One bar folded into the open bucket.
fn merge(into: &mut OhlcvBar, bar: &OhlcvBar) -> Result<(), BarError> {
    into.high = into.high.max(bar.high);
    into.low = into.low.min(bar.low);
    into.close = bar.close;
    into.volume = into
        .volume
        .checked_add(bar.volume)
        .ok_or(BarError::Volume)?;
    into.tick_count += bar.tick_count;
    Ok(())
}

/// Shared post-processing: snap timestamps to the bucket edges, check the series
/// is one instrument, normalize decimal scales.
///
/// The parallel pass checks one span at a time, so a symbol change exactly at a
/// span boundary would slip past every per-span check.
fn finish(mut bars: Vec<OhlcvBar>, timeframe: Timeframe) -> Result<Vec<OhlcvBar>, BarError> {
    let length = timeframe.to_nanos().ok_or(BarError::InvalidTimeframe)?;
    let mut symbol: Option<Symbol> = None;
    for bar in &mut bars {
        match &symbol {
            Some(expected) if *expected != bar.symbol => {
                return Err(BarError::MixedSymbols {
                    expected: expected.as_str().to_owned(),
                    found: bar.symbol.as_str().to_owned(),
                });
            }
            Some(_) => {}
            None => symbol = Some(bar.symbol.clone()),
        }
        let nanos = bar.ts_open.as_nanosecond();
        let start = timeframe
            .bucket_start(nanos)
            .ok_or(BarError::Timestamp { nanos })?;
        let end = start
            .checked_add(length)
            .ok_or(BarError::Timestamp { nanos })?;
        bar.ts_open = instant_of(start)?;
        bar.ts_close = instant_of(end)?;
        normalize_bar(bar);
    }
    Ok(bars)
}

/// Rescale a bar to at least [`BAR_SCALE_DP`] places.  Rescaling only adds
/// digits, so no value changes.
pub(crate) fn normalize_bar(bar: &mut OhlcvBar) {
    bar.open = normalize_price(bar.open);
    bar.high = normalize_price(bar.high);
    bar.low = normalize_price(bar.low);
    bar.close = normalize_price(bar.close);
    bar.volume = normalize_quantity(bar.volume);
}

/// Rescale a price to at least [`BAR_SCALE_DP`].
fn normalize_price(price: Price) -> Price {
    normalize(price.value()).map_or(price, |value| Price::new(value).unwrap_or(price))
}

/// Rescale a quantity to at least [`BAR_SCALE_DP`].
fn normalize_quantity(quantity: Quantity) -> Quantity {
    normalize(quantity.value()).map_or(quantity, |value| Quantity::new(value).unwrap_or(quantity))
}

/// The value at [`BAR_SCALE_DP`] places, or `None` when it already has them.
fn normalize(value: Decimal) -> Option<Decimal> {
    if value.is_zero() || value.scale() >= BAR_SCALE_DP {
        return None;
    }
    let mut rescaled = value;
    rescaled.rescale(BAR_SCALE_DP);
    Some(rescaled)
}

/// A tick at `seconds`, priced at `price`.
#[cfg(test)]
fn tick(seconds: i64, price: f64) -> Tick {
    Tick::new(
        Symbol::new("TEST").expect("a valid symbol"),
        Timestamp::from_second(seconds).expect("a second inside the jiff range"),
        Price::from_f64(price).expect("a finite price"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::timeframe::chain_sub_timeframe;

    fn ticks_at(prices: &[(i64, f64)]) -> Vec<Tick> {
        prices
            .iter()
            .map(|&(second, price)| tick(second, price))
            .collect()
    }

    #[test]
    fn buckets_are_epoch_aligned_and_drop_the_empty_ones() {
        // 0 s and 30 s are minute 0, 61 s is minute 1, 300 s is minute 5: the
        // minutes in between have no tick and produce no bar.
        let ticks = ticks_at(&[
            (0, 98_000.0),
            (30, 98_100.0),
            (61, 98_200.0),
            (300, 98_300.0),
        ]);
        let bars = aggregate_slice(&ticks, Timeframe::Minutes(1)).unwrap();

        assert_eq!(bars.len(), 3);
        assert_eq!(bars[0].tick_count, 2);
        assert_eq!(bars[0].high.as_f64(), 98_100.0);
        assert_eq!(bars[0].ts_open.as_nanosecond(), 0);
        assert_eq!(bars[0].ts_close.as_nanosecond(), 60 * 1_000_000_000);
        assert_eq!(bars[1].ts_open.as_nanosecond(), 60 * 1_000_000_000);
        assert_eq!(bars[2].ts_open.as_nanosecond(), 300 * 1_000_000_000);
    }

    #[test]
    fn a_single_bar_keeps_the_bucket_edges() {
        let ticks = ticks_at(&[(90, 100.0)]);
        let bars = aggregate_slice(&ticks, Timeframe::Minutes(1)).unwrap();
        assert_eq!(bars.len(), 1);
        assert_eq!(bars[0].ts_open.as_nanosecond(), 60 * 1_000_000_000);
        assert_eq!(bars[0].ts_close.as_nanosecond(), 120 * 1_000_000_000);
        assert_eq!(bars[0].open, bars[0].close);
    }

    #[test]
    fn a_bar_knows_its_colour() {
        let green = aggregate_slice(&ticks_at(&[(0, 100.0), (10, 101.0)]), Timeframe::Minutes(1))
            .unwrap()
            .remove(0);
        assert!(green.is_green());
        assert!(!green.is_red());

        let red = aggregate_slice(&ticks_at(&[(0, 101.0), (10, 100.0)]), Timeframe::Minutes(1))
            .unwrap()
            .remove(0);
        assert!(red.is_red());
        assert!(!red.is_green());
    }

    #[test]
    fn a_series_without_an_instrument_is_an_error() {
        // A row-shaped tick always names one, so this is reachable only through
        // the columns API; an empty answer would hide the mistake.
        let columns = TickColumns::from_rows([(0, "100".parse().unwrap())], None)
            .expect("a representable price");
        let error = aggregate_columns(columns.as_slice(), Timeframe::Minutes(1)).unwrap_err();
        assert!(
            matches!(
                error,
                BarError::Columns(crate::tick_column::ColumnError::NoSymbol)
            ),
            "{error}"
        );
    }

    #[test]
    fn unsorted_columns_terminate_instead_of_spinning() {
        // The parallel path cuts at bucket edges; an absolute search over an
        // unsorted slice can answer behind the cursor, which used to stand the
        // loop still.  The result is not meaningful, but it has to end.
        let mut timestamps: Vec<i64> = vec![1_000_000_000_000_000_000; 70_000];
        timestamps[PAR_AGGREGATE_MIN_TICKS] = 0;
        let prices = vec![1; timestamps.len()];
        let symbol = Symbol::new("ES").expect("a valid symbol");
        let columns = TickColumns::from_parts(timestamps, prices, 0, Some(symbol));
        let bars = aggregate_columns(columns.as_slice(), Timeframe::Minutes(1));
        assert!(bars.is_ok(), "{bars:?}");
    }

    #[test]
    fn a_late_tick_is_dropped_not_merged_backwards() {
        // Ticks must arrive sorted; one that lands in a closed bucket would
        // otherwise rewrite a bar that is already behind us.
        let ticks = ticks_at(&[(0, 100.0), (90, 101.0), (30, 102.0)]);
        let bars = aggregate_slice(&ticks, Timeframe::Minutes(1)).unwrap();
        assert_eq!(bars.len(), 2);
        assert_eq!(bars[0].high.as_f64(), 100.0);
        assert_eq!(bars[1].close.as_f64(), 101.0);
    }

    #[test]
    fn a_second_instrument_is_an_error() {
        let mut ticks = ticks_at(&[(0, 100.0), (10, 101.0)]);
        ticks[1].symbol = Symbol::new("OTHER").expect("a valid symbol");
        let error = aggregate_slice(&ticks, Timeframe::Minutes(1)).unwrap_err();
        assert!(
            matches!(
                error,
                BarError::Columns(crate::tick_column::ColumnError::MixedSymbols { ref found, .. })
                    if found == "OTHER"
            ),
            "{error}"
        );
    }

    #[test]
    #[allow(clippy::cast_precision_loss)]
    fn chained_bars_match_direct_aggregation_exactly() {
        // Three weeks of hourly ticks at uneven prices, so the chain has a
        // non-trivial open, close and extreme in every bucket — and a weekly
        // one crosses the days and the Monday anchor.
        let mut ticks = Vec::new();
        for hour in 0..(21 * 24) {
            for tenth in 0..6 {
                let second = hour * 3_600 + tenth * 600;
                let price = 100.0 + (hour % 37) as f64 + tenth as f64 / 10.0;
                ticks.push(tick(second, price));
            }
        }

        for timeframe in [
            Timeframe::Minutes(3),
            Timeframe::Hours(1),
            Timeframe::Hours(4),
            Timeframe::Days(1),
            Timeframe::Weeks(1),
        ] {
            let direct = aggregate_slice(&ticks, timeframe).unwrap();
            assert_ne!(direct.len(), 0);
            let rung = chain_sub_timeframe(timeframe).expect("a ladder rung");
            let sub = aggregate_slice(&ticks, rung).unwrap();
            let chained = aggregate_bars(sub, timeframe).unwrap();
            assert_eq!(direct, chained, "chain through {rung}");
        }
    }

    #[test]
    fn a_week_opens_on_a_monday() {
        // 1970-01-05 is day 4 since the epoch and a Monday, which is the anchor
        // weeks use; an epoch-aligned week would open on a Thursday and mislabel
        // every bar by four days.
        let bars = aggregate_slice(&ticks_at(&[(0, 100.0)]), Timeframe::Weeks(1)).unwrap();
        let day = bars[0].ts_open.as_nanosecond() / 86_400_000_000_000;
        assert_eq!((day - 4).rem_euclid(7), 0, "day {day} is not a Monday");
        assert!(day <= 0, "the tick's Thursday opens the Monday before it");
        assert_eq!(
            bars[0].ts_close.as_nanosecond() - bars[0].ts_open.as_nanosecond(),
            7 * 86_400_000_000_000
        );
    }

    #[test]
    fn the_parallel_path_matches_the_sequential_one() {
        let mut ticks = Vec::new();
        for i in 0..(PAR_AGGREGATE_MIN_TICKS + 5_000) {
            let second = i64::try_from(i).unwrap();
            let price = 100.0 + f64::from(u32::try_from(i % 97).unwrap());
            ticks.push(tick(second, price));
        }
        let columns = TickColumns::from_ticks(ticks).expect("rows fit");
        let parallel = aggregate_columns(columns.as_slice(), Timeframe::Minutes(1)).unwrap();
        let sequential = finish(
            aggregate_span(
                columns.as_slice(),
                Timeframe::Minutes(1),
                60 * 1_000_000_000,
                columns.symbol().expect("a named series"),
            ),
            Timeframe::Minutes(1),
        )
        .unwrap();
        assert_eq!(parallel, sequential);
    }

    #[test]
    fn parallel_weeks_do_not_share_a_bucket() {
        // 65k+ minute-spaced ticks span weeks, so the parallel pass must cut on
        // the weekly anchor rather than the epoch; an epoch cut would split one
        // week into two bars with the same label.
        let ticks: Vec<Tick> = (0..(PAR_AGGREGATE_MIN_TICKS + 5_000))
            .map(|i| tick(i64::try_from(i).unwrap() * 60, 100.0))
            .collect();
        let columns = TickColumns::from_ticks(ticks).expect("rows fit");
        let parallel = aggregate_columns(columns.as_slice(), Timeframe::Weeks(1)).unwrap();
        let sequential = finish(
            aggregate_span(
                columns.as_slice(),
                Timeframe::Weeks(1),
                7 * 86_400_000_000_000,
                columns.symbol().expect("a named series"),
            ),
            Timeframe::Weeks(1),
        )
        .unwrap();
        assert_eq!(parallel, sequential);
        assert!(
            parallel
                .windows(2)
                .all(|pair| pair[0].ts_open != pair[1].ts_open),
            "two bars share one weekly bucket"
        );
    }

    #[test]
    fn merging_bars_of_two_symbols_is_an_error() {
        let mut bars = aggregate_slice(&ticks_at(&[(0, 100.0)]), Timeframe::Minutes(1)).unwrap();
        let mut other = bars.clone();
        other[0].symbol = Symbol::new("OTHER").expect("a valid symbol");
        bars.extend(other);
        let error = aggregate_bars(bars, Timeframe::Minutes(5)).unwrap_err();
        assert!(
            matches!(error, BarError::MixedSymbols { ref found, .. } if found == "OTHER"),
            "{error}"
        );
    }

    #[test]
    fn a_symbol_change_at_a_span_boundary_is_an_error() {
        // Each span is homogeneous here, so only the pass over the joined output
        // can see the second instrument.
        let mut bars = aggregate_slice(&ticks_at(&[(0, 100.0)]), Timeframe::Minutes(1)).unwrap();
        let mut other = bars.clone();
        other[0].symbol = Symbol::new("OTHER").expect("a valid symbol");
        other[0].ts_open = instant_of(60 * 1_000_000_000).unwrap();
        bars.extend(other);
        let error = finish(bars, Timeframe::Minutes(1)).unwrap_err();
        assert!(
            matches!(error, BarError::MixedSymbols { ref found, .. } if found == "OTHER"),
            "{error}"
        );
    }

    #[test]
    fn a_wide_gap_does_not_materialise_its_empty_buckets() {
        // A year between two seconds: a per-bucket gap-fill would allocate a bar
        // per second over the whole span.
        let ticks = ticks_at(&[(0, 100.0), (365 * 24 * 3_600, 101.0)]);
        let bars = aggregate_slice(&ticks, Timeframe::Seconds(1)).unwrap();
        assert_eq!(bars.len(), 2);
        assert_eq!(bars[0].ts_open.as_nanosecond(), 0);
        assert_eq!(bars[1].open.as_f64(), 101.0);
    }

    #[test]
    fn a_non_positive_mantissa_is_skipped() {
        let symbol = Symbol::new("ES").expect("a valid symbol");
        let columns = TickColumns::from_parts(
            vec![0, 0, 1_000_000_000],
            vec![100, 0, 101],
            0,
            Some(symbol),
        );
        let bars = aggregate_columns(columns.as_slice(), Timeframe::Minutes(1)).unwrap();
        assert_eq!(bars.len(), 1);
        assert_eq!(bars[0].tick_count, 2);
        assert_eq!(bars[0].high.as_f64(), 101.0);
    }

    #[test]
    fn a_text_price_keeps_its_digits_through_a_bar() {
        let ticks = [
            Tick::new(
                Symbol::new("BTCUSD").expect("a valid symbol"),
                Timestamp::from_second(0).unwrap(),
                Price::new("98000.123456789".parse().unwrap()).expect("a positive price"),
            ),
            Tick::new(
                Symbol::new("BTCUSD").expect("a valid symbol"),
                Timestamp::from_second(10).unwrap(),
                Price::new("98000.987654321".parse().unwrap()).expect("a positive price"),
            ),
        ];
        let bars = aggregate_slice(&ticks, Timeframe::Minutes(1)).unwrap();
        assert_eq!(bars[0].open.to_string(), "98000.123456789");
        assert_eq!(bars[0].high.to_string(), "98000.987654321");
    }

    #[test]
    fn a_float_price_lands_on_eight_decimal_places() {
        let ticks = ticks_at(&[(0, 0.1), (10, 98_000.123_456_789)]);
        let bars = aggregate_slice(&ticks, Timeframe::Minutes(1)).unwrap();
        assert_eq!(bars[0].open.value(), Decimal::new(10_000_000, 8));
        assert_eq!(bars[0].close.value(), Decimal::new(9_800_012_345_679, 8));
    }
}
