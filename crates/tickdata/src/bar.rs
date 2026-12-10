//! OHLCV bars: the shared bar types and the tick-to-bar aggregation.
//!
//! Ticks carry `f64`; bars carry [`Decimal`] so a bucket's open, high, low and
//! close keep an exact scale.  The conversion is the one place the two meet: a
//! tick price is rounded to [`TICK_SCALE_DP`] decimal places on the way in.
//!
//! Aggregation is associative over aligned buckets: open is the first tick's
//! price, close the last, high and low the extremes, volume and tick count the
//! sums.  That is what lets [`aggregate_bars`] build a larger timeframe from
//! smaller ones and still match [`aggregate`] over the same ticks, value for
//! value.
//!
//! Buckets follow the timeframe's own anchor — the Unix epoch for seconds
//! through days, the first Monday after it for weeks — through
//! [`Timeframe::bucket_start`], and the aggregator's timestamps are snapped to
//! the bucket edges afterwards.  Buckets with no ticks are dropped: the series
//! carries bars, not a flat placeholder for an hour the market was shut.

use fin_primitives::{
    ohlcv::{OhlcvAggregator, OhlcvBar, Timeframe},
    tick::Tick as FinTick,
    types::{NanoTimestamp, Price, Quantity, Side, Symbol as FinSymbol},
};
use rayon::prelude::*;
use rust_decimal::Decimal;

use crate::{source::SourceError, tick::Tick};

/// Decimal places a tick value is rounded to on its way into a bar.
///
/// `f64` cannot hold 0.1 exactly; `Decimal::from_f64_retain` would keep the
/// binary tail (28 digits of it) and every bar would carry a different scale.
/// Rounding to eight places gives 0.1 back and keeps crypto quotes that use them.
pub const TICK_SCALE_DP: u32 = 8;

/// Decimal places every bar value is rescaled to, when it has fewer.
///
/// Rescaling only ever adds digits, so this never rounds.  One uniform minimum
/// scale is what lets the cache store each column at one scale.
pub const BAR_SCALE_DP: u32 = 5;

/// Minimum tick count before the parallel bucket-chunked path kicks in.
///
/// Below this the sequential aggregator avoids thread-pool overhead.
const PAR_AGGREGATE_MIN_TICKS: usize = 1 << 16;

/// Widest tick gap one aggregator span keeps.
///
/// The upstream aggregator emits one gap-fill bar per empty bucket, so a decade
/// of missing seconds would materialise tens of millions of bars in a single
/// `push_tick`. A wider gap closes the span and starts another, which produces
/// the same bars without the intervening allocation.
const MAX_GAP_BUCKETS: i64 = 4096;

/// The standard rungs, in minutes, that chained aggregation may pass through.
///
/// Every pair divides evenly, so a bucket at one rung is a whole number of
/// buckets at the rung below it.
const CHAIN_LADDER_MINUTES: &[u32] = &[1, 5, 15, 60, 240, 720, 1440, 10080];

/// Ticks could not be turned into bars.
#[derive(Debug, derive_more::Display, derive_more::Error)]
pub enum BarError {
    /// The tick source reported a failure.
    #[display("tick source failed")]
    Source(SourceError),

    /// A tick's price cannot be a bar price.
    #[display("tick price {value} is not a positive price")]
    Price {
        /// The price the tick carried.
        value: f64,
    },

    /// A tick's size cannot be a bar volume.
    #[display("tick size {value} is not a non-negative size")]
    Size {
        /// The size the tick carried.
        value: f64,
    },

    /// A tick's symbol cannot name a bar series.
    #[display("tick symbol {symbol:?} is not a valid symbol")]
    Symbol {
        /// The symbol the tick carried.
        symbol: String,
    },

    /// A tick's timestamp does not fit a nanosecond bar.
    #[display("tick timestamp {nanos} ns does not fit a bar")]
    Timestamp {
        /// The timestamp in nanoseconds.
        nanos: i128,
    },

    /// The timeframe has no duration, so it cannot bucket anything.
    #[display("the timeframe has no duration")]
    InvalidTimeframe,

    /// Bars of two instruments would have merged into one series.
    #[display("cannot merge bars of {found} into a {expected} series")]
    MixedSymbols {
        /// The series' symbol.
        expected: String,
        /// The bar's symbol.
        found: String,
    },
}

/// The tick source reported a failure.
impl From<SourceError> for BarError {
    fn from(error: SourceError) -> Self {
        Self::Source(error)
    }
}

/// Aggregate a tick stream into OHLCV bars.
///
/// Ticks must arrive in ascending timestamp order; an out-of-order tick is a late
/// tick and the upstream aggregator drops it.  One series holds one instrument:
/// a tick of another symbol is an error.
///
/// Buckets that received no tick are dropped, timestamps are snapped to the
/// bucket edges, and every value is rescaled to at least [`BAR_SCALE_DP`].
///
/// Large inputs aggregate in parallel at bucket boundaries, which produces the
/// same bars as the sequential pass.
///
/// # Errors
///
/// Returns [`BarError::Source`] when the stream fails, [`BarError::Price`] or
/// [`BarError::Size`] for a tick the bar types refuse, [`BarError::Symbol`] for
/// a symbol a bar cannot carry, [`BarError::MixedSymbols`] for a second
/// instrument, and [`BarError::InvalidTimeframe`] for a zero-length timeframe.
///
/// # Examples
///
/// ```
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// use fin_primitives::ohlcv::Timeframe;
/// use tickdata::{Price, Size, Symbol, Tick, Timestamp, aggregate};
///
/// let tick = |second: i64, price: f64| {
///     Ok(Tick::new(
///         Symbol::new("BTCUSD"),
///         Timestamp::from_second(second).expect("a second inside the jiff range"),
///         Price::new(price),
///         Size::new(1.0),
///     ))
/// };
/// let ticks = [tick(0, 98_000.0), tick(30, 98_100.0), tick(61, 98_200.0)];
/// let bars = aggregate(ticks, Timeframe::Minutes(1))?;
///
/// // Ticks at 0 s and 30 s fall in minute 0; 61 s opens minute 1.
/// assert_eq!(bars.len(), 2);
/// assert_eq!(bars[0].close.to_f64(), 98_100.0);
/// assert_eq!(bars[1].open.to_f64(), 98_200.0);
/// # Ok(())
/// # }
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
/// The deserialization-free core of [`aggregate`], for callers that hold parsed
/// ticks.  The same ordering, bucketing and scaling rules apply.
///
/// # Errors
///
/// The same failures as [`aggregate`], minus the source.
///
/// # Examples
///
/// ```
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// use fin_primitives::ohlcv::Timeframe;
/// use tickdata::{Price, Size, Symbol, Tick, Timestamp, aggregate_slice};
///
/// let ticks = [
///     Tick::new(
///         Symbol::new("ES"),
///         Timestamp::from_second(0)?,
///         Price::new(100.0),
///         Size::new(2.0),
///     ),
///     Tick::new(
///         Symbol::new("ES"),
///         Timestamp::from_second(90)?,
///         Price::new(101.0),
///         Size::new(1.0),
///     ),
/// ];
/// let bars = aggregate_slice(&ticks, Timeframe::Minutes(5))?;
///
/// assert_eq!(bars.len(), 1);
/// assert_eq!(bars[0].tick_count, 2);
/// assert_eq!(bars[0].volume.to_f64(), 3.0);
/// # Ok(())
/// # }
/// ```
pub fn aggregate_slice(ticks: &[Tick], timeframe: Timeframe) -> Result<Vec<OhlcvBar>, BarError> {
    let tf_nanos = timeframe
        .to_nanos()
        .map_err(|_| BarError::InvalidTimeframe)?;
    if tf_nanos <= 0 || ticks.len() < PAR_AGGREGATE_MIN_TICKS {
        return finish(aggregate_sequential(ticks, timeframe)?, timeframe);
    }
    // Parallel span boundaries: whole timeframe buckets, packed so every span
    // covers at least `PAR_AGGREGATE_MIN_TICKS` ticks — one span per bucket would
    // mean hundreds of thousands of tiny chunks at M1 (rayon plus
    // aggregator-construction overhead swamping the work).  Walk bucket edges
    // with a binary search per span — O(spans · log n).
    let mut cuts: Vec<usize> = Vec::new();
    let mut start = 0usize;
    while ticks.len() - start > PAR_AGGREGATE_MIN_TICKS {
        let probe = start + PAR_AGGREGATE_MIN_TICKS;
        let bucket_end = i128::from(
            bucket_start(timeframe, ticks[probe].timestamp.as_nanosecond())
                .ok_or(BarError::InvalidTimeframe)?,
        ) + i128::from(tf_nanos);
        let end =
            ticks[probe..].partition_point(|t| t.timestamp.as_nanosecond() < bucket_end) + probe;
        cuts.push(end);
        start = end;
    }
    cuts.push(ticks.len());
    let mut spans: Vec<(usize, usize)> = Vec::with_capacity(cuts.len());
    let mut prev = 0usize;
    for end in &cuts {
        spans.push((prev, *end));
        prev = *end;
    }
    let parts: Vec<Result<Vec<OhlcvBar>, BarError>> = spans
        .into_par_iter()
        .map(|(from, to)| aggregate_sequential(&ticks[from..to], timeframe))
        .collect();
    let mut bars: Vec<OhlcvBar> = Vec::new();
    for part in parts {
        bars.extend(part?);
    }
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
/// Gap-fill bars (`tick_count == 0`) are dropped.
///
/// # Errors
///
/// Returns [`BarError::MixedSymbols`] when two instruments appear, and
/// [`BarError::InvalidTimeframe`] for a zero-length timeframe.
///
/// # Examples
///
/// ```
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// use fin_primitives::ohlcv::Timeframe;
/// use tickdata::{Price, Size, Symbol, Tick, Timestamp, aggregate, aggregate_bars};
///
/// let tick = |second: i64, price: f64| {
///     Ok(Tick::new(
///         Symbol::new("ES"),
///         Timestamp::from_second(second).expect("a second inside the jiff range"),
///         Price::new(price),
///         Size::new(1.0),
///     ))
/// };
/// let ticks = [tick(0, 100.0), tick(60, 101.0), tick(120, 99.0)];
/// let minutes = aggregate(ticks, Timeframe::Minutes(1))?;
/// let bars = aggregate_bars(minutes, Timeframe::Minutes(2))?;
///
/// assert_eq!(bars.len(), 2);
/// assert_eq!(bars[0].open.to_f64(), 100.0);
/// assert_eq!(bars[0].close.to_f64(), 101.0);
/// # Ok(())
/// # }
/// ```
pub fn aggregate_bars(
    bars: impl IntoIterator<Item = OhlcvBar>,
    timeframe: Timeframe,
) -> Result<Vec<OhlcvBar>, BarError> {
    let tf_nanos = timeframe
        .to_nanos()
        .map_err(|_| BarError::InvalidTimeframe)?;
    let mut out: Vec<OhlcvBar> = Vec::new();
    let mut symbol: Option<FinSymbol> = None;
    for bar in bars {
        if bar.tick_count == 0 {
            continue;
        }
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
        let bucket = bucket_start(timeframe, i128::from(bar.ts_open.nanos()))
            .ok_or(BarError::InvalidTimeframe)?;
        match out.last_mut() {
            Some(last) if last.ts_open.nanos() == bucket => merge(last, &bar),
            _ => out.push(OhlcvBar {
                symbol: bar.symbol.clone(),
                open: bar.open,
                high: bar.high,
                low: bar.low,
                close: bar.close,
                volume: bar.volume,
                ts_open: NanoTimestamp::new(bucket),
                ts_close: NanoTimestamp::new(bucket + tf_nanos),
                tick_count: bar.tick_count,
            }),
        }
    }
    for bar in &mut out {
        normalize_bar(bar);
    }
    Ok(out)
}

/// The largest standard rung strictly below `timeframe` that tiles it exactly.
///
/// `None` when no rung divides the timeframe, in which case the series is
/// aggregated from ticks directly.  A rung's buckets align with a multiple's
/// because every rung snaps to the Unix epoch.
///
/// # Examples
///
/// ```
/// use fin_primitives::ohlcv::Timeframe;
/// use tickdata::chain_sub_timeframe;
///
/// assert_eq!(
///     chain_sub_timeframe(Timeframe::Minutes(15)).map(|tf| tf.to_nanos().unwrap()),
///     Some(5 * 60 * 1_000_000_000),
/// );
/// assert!(chain_sub_timeframe(Timeframe::Seconds(90)).is_none());
/// ```
#[must_use]
pub fn chain_sub_timeframe(timeframe: Timeframe) -> Option<Timeframe> {
    let tf_nanos = timeframe.to_nanos().ok()?;
    CHAIN_LADDER_MINUTES.iter().rev().find_map(|&minutes| {
        let nanos = i64::from(minutes)
            .checked_mul(60)?
            .checked_mul(1_000_000_000)?;
        (nanos < tf_nanos && tf_nanos % nanos == 0).then_some(Timeframe::Minutes(minutes))
    })
}

/// Parse a timeframe written as a count and a unit: `30s`, `1m`, `4h`, `1d`,
/// `1w`.
///
/// # Examples
///
/// ```
/// use fin_primitives::ohlcv::Timeframe;
/// use tickdata::parse_timeframe;
///
/// assert!(matches!(parse_timeframe("1h"), Some(Timeframe::Hours(1))));
/// assert!(matches!(
///     parse_timeframe("15m"),
///     Some(Timeframe::Minutes(15))
/// ));
/// assert!(parse_timeframe("0m").is_none());
/// assert!(parse_timeframe("m").is_none());
/// assert!(parse_timeframe("1y").is_none());
/// ```
#[must_use]
pub fn parse_timeframe(text: &str) -> Option<Timeframe> {
    let text = text.trim();
    let split = text.find(|c: char| !c.is_ascii_digit())?;
    let (digits, unit) = text.split_at(split);
    let count: u32 = digits.parse().ok()?;
    if count == 0 {
        return None;
    }
    match unit {
        "s" => Some(Timeframe::Seconds(count)),
        "m" => Some(Timeframe::Minutes(count)),
        "h" => Some(Timeframe::Hours(count)),
        "d" => Some(Timeframe::Days(count)),
        "w" => Some(Timeframe::Weeks(count)),
        _ => None,
    }
}

/// The short label a timeframe is named by: `30s`, `1m`, `1h`, `1d`, `1w`.
///
/// # Examples
///
/// ```
/// use fin_primitives::ohlcv::Timeframe;
/// use tickdata::timeframe_label;
///
/// assert_eq!(timeframe_label(Timeframe::Minutes(15)), "15m");
/// assert_eq!(timeframe_label(Timeframe::Weeks(1)), "1w");
/// ```
#[must_use]
pub fn timeframe_label(timeframe: Timeframe) -> String {
    match timeframe {
        Timeframe::Seconds(n) => format!("{n}s"),
        Timeframe::Minutes(n) => format!("{n}m"),
        Timeframe::Hours(n) => format!("{n}h"),
        Timeframe::Days(n) => format!("{n}d"),
        Timeframe::Weeks(n) => format!("{n}w"),
    }
}

/// The sequential streaming aggregator over one whole-bucket-aligned tick range.
fn aggregate_sequential(ticks: &[Tick], timeframe: Timeframe) -> Result<Vec<OhlcvBar>, BarError> {
    let tf_nanos = timeframe
        .to_nanos()
        .map_err(|_| BarError::InvalidTimeframe)?;
    let mut bars: Vec<OhlcvBar> = Vec::new();
    let mut aggregator: Option<OhlcvAggregator> = None;
    let mut symbol: Option<FinSymbol> = None;
    let mut last_bucket: Option<i64> = None;

    for tick in ticks {
        let fin_tick = convert_tick(tick)?;
        match &symbol {
            Some(expected) if *expected != fin_tick.symbol => {
                return Err(BarError::MixedSymbols {
                    expected: expected.as_str().to_owned(),
                    found: fin_tick.symbol.as_str().to_owned(),
                });
            }
            Some(_) => {}
            None => symbol = Some(fin_tick.symbol.clone()),
        }
        let bucket = bucket_start(timeframe, i128::from(fin_tick.timestamp.nanos()))
            .ok_or(BarError::InvalidTimeframe)?;

        // Close the span across a gap wide enough that the upstream aggregator
        // would materialise a gap-fill bar per empty bucket.
        if last_bucket.is_some_and(|last| bucket.saturating_sub(last) > MAX_GAP_BUCKETS * tf_nanos)
        {
            if let Some(open) = aggregator.as_mut()
                && let Some(bar) = open.flush()
                && bar.tick_count > 0
            {
                bars.push(bar);
            }
            aggregator = None;
        }

        let aggregator = match aggregator.as_mut() {
            Some(open) => open,
            None => aggregator.insert(
                OhlcvAggregator::new(fin_tick.symbol.clone(), timeframe)
                    .map_err(|_| BarError::InvalidTimeframe)?,
            ),
        };
        for bar in aggregator
            .push_tick(&fin_tick)
            .map_err(|_| BarError::InvalidTimeframe)?
        {
            if bar.tick_count > 0 {
                bars.push(bar);
            }
        }
        last_bucket = Some(bucket);
    }
    if let Some(open) = aggregator.as_mut()
        && let Some(bar) = open.flush()
        && bar.tick_count > 0
    {
        bars.push(bar);
    }
    Ok(bars)
}

/// The start of the bucket `nanos` falls in, in nanoseconds.
fn bucket_start(timeframe: Timeframe, nanos: i128) -> Option<i64> {
    let nanos = i64::try_from(nanos).ok()?;
    timeframe
        .bucket_start(NanoTimestamp::new(nanos))
        .ok()
        .map(|timestamp| timestamp.nanos())
}

/// One tick in the bar crate's own shapes.
fn convert_tick(tick: &Tick) -> Result<FinTick, BarError> {
    let price = decimal_of(tick.price.as_f64()).ok_or(BarError::Price {
        value: tick.price.as_f64(),
    })?;
    let price = Price::new(price).map_err(|_| BarError::Price {
        value: tick.price.as_f64(),
    })?;
    let size = decimal_of(tick.size.as_f64()).ok_or(BarError::Size {
        value: tick.size.as_f64(),
    })?;
    let size = Quantity::new(size).map_err(|_| BarError::Size {
        value: tick.size.as_f64(),
    })?;
    let symbol = FinSymbol::new(tick.symbol.as_str()).map_err(|_| BarError::Symbol {
        symbol: tick.symbol.as_str().to_owned(),
    })?;
    let nanos = tick.timestamp.as_nanosecond();
    let nanos = i64::try_from(nanos).map_err(|_| BarError::Timestamp { nanos })?;
    Ok(FinTick::new(
        symbol,
        price,
        size,
        Side::Bid,
        NanoTimestamp::new(nanos),
    ))
}

/// A tick value as a decimal at [`TICK_SCALE_DP`] places.
fn decimal_of(value: f64) -> Option<Decimal> {
    Decimal::from_f64_retain(value).map(|decimal| decimal.round_dp(TICK_SCALE_DP))
}

/// One bar folded into the open bucket.
fn merge(into: &mut OhlcvBar, bar: &OhlcvBar) {
    into.high = into.high.max(bar.high);
    into.low = into.low.min(bar.low);
    into.close = bar.close;
    into.volume = into.volume + bar.volume;
    into.tick_count += bar.tick_count;
}

/// Shared post-processing: drop gap-fill bars, snap timestamps to bucket edges,
/// normalize decimal scales.
///
/// The upstream aggregator stamps `ts_open`/`ts_close` with the tick timestamps
/// instead of the aligned bucket edges, which breaks instant-to-bar lookups at a
/// boundary.  Snap both to the bucket.
fn finish(mut bars: Vec<OhlcvBar>, timeframe: Timeframe) -> Result<Vec<OhlcvBar>, BarError> {
    let tf_nanos = timeframe
        .to_nanos()
        .map_err(|_| BarError::InvalidTimeframe)?;
    bars.retain(|bar| bar.tick_count > 0);
    // The parallel pass checks one span at a time, so a symbol change exactly at
    // a span boundary would slip past every per-span check.
    let mut symbol: Option<FinSymbol> = None;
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
        let bucket = bucket_start(timeframe, i128::from(bar.ts_open.nanos()))
            .ok_or(BarError::InvalidTimeframe)?;
        bar.ts_open = NanoTimestamp::new(bucket);
        bar.ts_close = NanoTimestamp::new(bucket + tf_nanos);
        normalize_bar(bar);
    }
    Ok(bars)
}

/// Rescale a bar to at least [`BAR_SCALE_DP`] places.  Rescaling only adds
/// digits, so no value changes.
fn normalize_bar(bar: &mut OhlcvBar) {
    bar.open = normalize_price(bar.open);
    bar.high = normalize_price(bar.high);
    bar.low = normalize_price(bar.low);
    bar.close = normalize_price(bar.close);
    bar.volume = normalize_quantity(bar.volume);
}

/// Rescale a price to at least [`BAR_SCALE_DP`].
fn normalize_price(price: Price) -> Price {
    let mut value = price.value();
    if value.scale() < BAR_SCALE_DP {
        value.rescale(BAR_SCALE_DP);
    }
    Price::new(value).expect("rescaling preserves a valid positive price")
}

/// Rescale a quantity to at least [`BAR_SCALE_DP`].  Zero stays at scale 0, the
/// aggregator's gap-fill shape.
fn normalize_quantity(quantity: Quantity) -> Quantity {
    if quantity.is_zero() {
        return quantity;
    }
    let mut value = quantity.value();
    if value.scale() < BAR_SCALE_DP {
        value.rescale(BAR_SCALE_DP);
    }
    Quantity::new(value).expect("rescaling preserves a valid non-negative quantity")
}

/// A tick at `seconds`, priced at `price` and sized at `size`.
#[cfg(test)]
fn tick(seconds: i64, price: f64, size: f64) -> Tick {
    Tick::new(
        crate::tick::Symbol::new("TEST"),
        crate::tick::Timestamp::from_second(seconds).expect("a second inside the jiff range"),
        crate::tick::Price::new(price),
        crate::tick::Size::new(size),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ticks_at(prices: &[(i64, f64)]) -> Vec<Tick> {
        prices
            .iter()
            .map(|&(second, price)| tick(second, price, 1.0))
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
        assert_eq!(bars[0].high.to_f64(), 98_100.0);
        assert_eq!(bars[0].ts_open.nanos(), 0);
        assert_eq!(bars[0].ts_close.nanos(), 60 * 1_000_000_000);
        assert_eq!(bars[1].ts_open.nanos(), 60 * 1_000_000_000);
        assert_eq!(bars[2].ts_open.nanos(), 300 * 1_000_000_000);
    }

    #[test]
    fn a_single_bar_keeps_the_bucket_edges() {
        let ticks = ticks_at(&[(90, 100.0)]);
        let bars = aggregate_slice(&ticks, Timeframe::Minutes(1)).unwrap();
        assert_eq!(bars.len(), 1);
        assert_eq!(bars[0].ts_open.nanos(), 60 * 1_000_000_000);
        assert_eq!(bars[0].ts_close.nanos(), 120 * 1_000_000_000);
        assert_eq!(bars[0].open, bars[0].close);
    }

    #[test]
    fn a_price_the_bar_type_refuses_is_an_error() {
        let ticks = ticks_at(&[(0, 100.0), (10, -1.0), (20, 101.0)]);
        let error = aggregate_slice(&ticks, Timeframe::Minutes(1)).unwrap_err();
        assert!(matches!(error, BarError::Price { .. }), "{error}");
    }

    #[test]
    fn a_second_instrument_is_an_error() {
        let mut ticks = ticks_at(&[(0, 100.0), (10, 101.0)]);
        ticks[1].symbol = crate::tick::Symbol::new("OTHER");
        let error = aggregate_slice(&ticks, Timeframe::Minutes(1)).unwrap_err();
        assert!(
            matches!(error, BarError::MixedSymbols { ref found, .. } if found == "OTHER"),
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
                ticks.push(tick(second, price, 0.5));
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
            assert_eq!(direct, chained, "chain through {}", timeframe_label(rung));
        }
    }

    #[test]
    fn a_week_opens_on_a_monday() {
        // 1970-01-05 is day 4 since the epoch and a Monday, which is the anchor
        // the bar types use for weeks; an epoch-aligned week would open on a
        // Thursday and mislabel every bar by four days.
        let bars = aggregate_slice(&ticks_at(&[(0, 100.0)]), Timeframe::Weeks(1)).unwrap();
        // Day 4 (1970-01-05) is a Monday, so a Monday's day index is 4 modulo 7;
        // the tick itself landed on Thursday day 0.
        let day = bars[0].ts_open.nanos() / 86_400_000_000_000;
        assert_eq!((day - 4).rem_euclid(7), 0, "day {day} is not a Monday");
        assert!(day <= 0, "the tick's Thursday opens the Monday before it");
        assert_eq!(
            bars[0].ts_close.nanos() - bars[0].ts_open.nanos(),
            7 * 86_400_000_000_000
        );
    }

    #[test]
    fn the_parallel_path_matches_the_sequential_one() {
        let mut ticks = Vec::new();
        for i in 0..(PAR_AGGREGATE_MIN_TICKS + 5_000) {
            let second = i64::try_from(i).unwrap();
            let price = 100.0 + f64::from(u32::try_from(i % 97).unwrap());
            ticks.push(tick(second, price, 1.0));
        }
        let parallel = aggregate_slice(&ticks, Timeframe::Minutes(1)).unwrap();
        let sequential = finish(
            aggregate_sequential(&ticks, Timeframe::Minutes(1)).unwrap(),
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
            .map(|i| tick(i64::try_from(i).unwrap() * 60, 100.0, 1.0))
            .collect();
        let parallel = aggregate_slice(&ticks, Timeframe::Weeks(1)).unwrap();
        let sequential = finish(
            aggregate_sequential(&ticks, Timeframe::Weeks(1)).unwrap(),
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
        other[0].symbol = FinSymbol::new("OTHER").unwrap();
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
        other[0].symbol = FinSymbol::new("OTHER").unwrap();
        other[0].ts_open = NanoTimestamp::new(60 * 1_000_000_000);
        bars.extend(other);
        let error = finish(bars, Timeframe::Minutes(1)).unwrap_err();
        assert!(
            matches!(error, BarError::MixedSymbols { ref found, .. } if found == "OTHER"),
            "{error}"
        );
    }

    #[test]
    fn a_wide_gap_does_not_materialise_its_empty_buckets() {
        // A year between two seconds: one aggregator would allocate a gap-fill
        // bar per second over the whole span.
        let ticks = ticks_at(&[(0, 100.0), (365 * 24 * 3_600, 101.0)]);
        let bars = aggregate_slice(&ticks, Timeframe::Seconds(1)).unwrap();
        assert_eq!(bars.len(), 2);
        assert_eq!(bars[0].ts_open.nanos(), 0);
        assert_eq!(bars[1].open.to_f64(), 101.0);
    }

    #[test]
    fn chain_rungs_tile_and_stop_where_they_do_not() {
        assert_eq!(
            chain_sub_timeframe(Timeframe::Minutes(15)).and_then(|tf| tf.to_nanos().ok()),
            Some(5 * 60 * 1_000_000_000)
        );
        assert_eq!(
            chain_sub_timeframe(Timeframe::Hours(4)).and_then(|tf| tf.to_nanos().ok()),
            Some(60 * 60 * 1_000_000_000)
        );
        assert!(chain_sub_timeframe(Timeframe::Minutes(1)).is_none());
        assert!(chain_sub_timeframe(Timeframe::Seconds(90)).is_none());
    }

    #[test]
    fn a_timeframe_round_trips_through_its_label() {
        for text in ["30s", "1m", "15m", "4h", "1d", "1w"] {
            let timeframe = parse_timeframe(text).expect(text);
            assert_eq!(timeframe_label(timeframe), text);
        }
        for text in ["", "0m", "m", "-1m", "1y", "1M", "1 m"] {
            assert!(parse_timeframe(text).is_none(), "{text:?}");
        }
    }

    #[test]
    fn a_f64_price_lands_on_eight_decimal_places() {
        let ticks = ticks_at(&[(0, 0.1), (10, 98_000.123_456_789)]);
        let bars = aggregate_slice(&ticks, Timeframe::Minutes(1)).unwrap();
        assert_eq!(bars[0].open.value(), Decimal::new(10_000_000, 8));
        assert_eq!(bars[0].close.value(), Decimal::new(9_800_012_345_679, 8));
    }
}
