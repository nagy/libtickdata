//! Ticks in the shape a reader wants them: two `i64` columns, never a row
//! struct.
//!
//! A [`Tick`] is a `Symbol` (24 B), an instant, and a decimal price: 48 to 64
//! bytes for what a reader of a price series actually needs, an ordered
//! sequence of `(timestamp, price)`.  A price is exact as a [`Decimal`] mantissa
//! plus one scale per series, which is [`TickColumns`]: 16 bytes per tick, and
//! the series maps straight out of the store (see
//! [`crate::tick_archive`]).
//!
//! Three rules keep the columns exact:
//!
//! - every price in a series shares [`TickSlice::price_scale`]; a narrower value
//!   is widened by multiplying its mantissa by a power of ten, which is exact
//!   for any [`Decimal`] that fits an `i64`;
//! - a mantissa that would not fit an `i64` after widening is not representable
//!   here and is refused, never rounded;
//! - comparisons run on mantissas (one scale, so the ordering of the mantissas
//!   is the ordering of the prices), and a [`Price`] is rebuilt only where a
//!   value is handed out.
//!
//! A tick carries no traded size and no side: bar volume is zero, and the CSV
//! and Parquet readers ignore those columns when a file has them.
//!
//! An instant is `i64` nanoseconds since the Unix epoch — about ±292 years — so
//! a tick outside that range cannot become a column and the row is refused.
//! A series carries at most one instrument, and one that names none cannot be
//! aggregated: [`crate::bar::aggregate_columns`] says so instead of answering an
//! empty series.

use rust_decimal::Decimal;

use crate::tick::{Price, Symbol, Tick};

/// Rows the columns cannot represent exactly, or as one series.
#[derive(Debug, Clone, PartialEq, Eq, derive_more::Display, derive_more::Error)]
pub enum ColumnError {
    /// A price that does not fit an `i64` mantissa at the series scale.
    ///
    /// `widest` is the price whose own scale set the series scale: the row a
    /// reader has to edit, where `price` is the innocent row it displaced.
    #[display(
        "price {price} does not fit an i64 mantissa at the series scale {scale}, which the price \
         {widest} sets"
    )]
    Overflow {
        /// The value that did not fit.
        price: Decimal,
        /// The series scale it would have to be expressed at.
        scale: u32,
        /// The widest-scale price that set that scale.
        widest: Decimal,
    },

    /// A series that names no instrument, so it cannot be aggregated.
    #[display("a tick series with no instrument cannot be aggregated")]
    NoSymbol,

    /// An instant the columns' `i64` nanoseconds cannot hold.
    #[display("instant {nanos} ns does not fit the tick columns")]
    OutOfRange {
        /// The instant in nanoseconds.
        nanos: i128,
    },

    /// Two instruments in one series.
    #[display("cannot put {found} into a {expected} series")]
    MixedSymbols {
        /// The series' instrument.
        expected: String,
        /// The row's instrument.
        found: String,
    },
}

/// A whole tick series as columns.
///
/// Built by the loaders and the cache, read as a [`TickSlice`].
#[derive(Debug, Clone)]
pub struct TickColumns {
    /// Ascending timestamps in nanoseconds; equal instants keep source order.
    timestamps: Vec<i64>,
    /// Price mantissas at [`Self::price_scale`].
    prices: Vec<i64>,
    /// The decimal scale every mantissa in `prices` is expressed in.
    price_scale: u32,
    /// The instrument the series carries, when any row named one.
    symbol: Option<Symbol>,
}

impl TickColumns {
    /// Columns from raw parts, for a caller that already has them in order.
    ///
    /// # Panics
    ///
    /// Panics when the two columns disagree on length — a caller that built
    /// them by hand, not one that loaded a series.
    #[must_use]
    pub fn from_parts(
        timestamps: Vec<i64>,
        prices: Vec<i64>,
        price_scale: u32,
        symbol: Option<Symbol>,
    ) -> Self {
        assert_eq!(
            timestamps.len(),
            prices.len(),
            "tick columns must have one price per timestamp"
        );
        Self {
            timestamps,
            prices,
            price_scale,
            symbol,
        }
    }

    /// Columns from `(nanoseconds, price)` rows, widened to the widest scale the
    /// rows carry and *not* sorted.
    ///
    /// # Errors
    ///
    /// [`ColumnError`] when a mantissa does not fit an `i64` at the widest
    /// scale, which means the value cannot be represented exactly.
    pub fn from_rows(
        rows: impl IntoIterator<Item = (i64, Decimal)>,
        symbol: Option<Symbol>,
    ) -> Result<Self, ColumnError> {
        let rows: Vec<(i64, Decimal)> = rows.into_iter().collect();
        let Some((_, widest)) = rows.iter().max_by_key(|(_, price)| price.scale()) else {
            return Ok(Self::from_parts(Vec::new(), Vec::new(), 0, symbol));
        };
        let price_scale = widest.scale();
        let widest = *widest;
        let mut timestamps = Vec::with_capacity(rows.len());
        let mut prices = Vec::with_capacity(rows.len());
        for (ts, price) in rows {
            let mantissa = i64::try_from(price.mantissa())
                .ok()
                .and_then(|mantissa| widen(mantissa, price.scale(), price_scale))
                .ok_or(ColumnError::Overflow {
                    price,
                    scale: price_scale,
                    widest,
                })?;
            timestamps.push(ts);
            prices.push(mantissa);
        }
        Ok(Self::from_parts(timestamps, prices, price_scale, symbol))
    }

    /// Columns from row-shaped ticks — the seam for a source that produces
    /// [`Tick`]s rather than columns.
    ///
    /// # Errors
    ///
    /// [`ColumnError`] when a mantissa does not fit an `i64` at the series
    /// scale.
    pub fn from_ticks(ticks: impl IntoIterator<Item = Tick>) -> Result<Self, ColumnError> {
        let mut symbol: Option<Symbol> = None;
        let mut rows: Vec<(i64, Decimal)> = Vec::new();
        for tick in ticks {
            let Tick {
                symbol: tick_symbol,
                timestamp,
                price,
            } = tick;
            match &symbol {
                Some(expected) if *expected != tick_symbol => {
                    return Err(ColumnError::MixedSymbols {
                        expected: expected.to_string(),
                        found: tick_symbol.to_string(),
                    });
                }
                Some(_) => {}
                None => symbol = Some(tick_symbol),
            }
            let nanos =
                i64::try_from(timestamp.as_nanosecond()).map_err(|_| ColumnError::OutOfRange {
                    nanos: timestamp.as_nanosecond(),
                })?;
            rows.push((nanos, price.value()));
        }
        Self::from_rows(rows, symbol)
    }

    /// Split the columns into their timestamp and price vectors and scale.
    pub(crate) fn into_parts(self) -> (Vec<i64>, Vec<i64>, u32) {
        (self.timestamps, self.prices, self.price_scale)
    }

    /// The series as a borrowed slice.
    #[must_use]
    pub fn as_slice(&self) -> TickSlice<'_> {
        TickSlice {
            timestamps: &self.timestamps,
            prices: &self.prices,
            price_scale: self.price_scale,
            symbol: self.symbol.as_ref(),
        }
    }

    /// The decimal scale of the price column.
    #[must_use]
    pub const fn price_scale(&self) -> u32 {
        self.price_scale
    }

    /// The instrument the series carries, if any row named one.
    #[must_use]
    pub const fn symbol(&self) -> Option<&Symbol> {
        self.symbol.as_ref()
    }

    /// How many ticks the series holds.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.timestamps.len()
    }

    /// Whether the series holds no tick.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.timestamps.is_empty()
    }

    /// Widen every mantissa to `scale` in place.
    ///
    /// Answers `false` when a value would not fit an `i64`, which means it
    /// cannot be represented exactly at that scale.  A scale that is already
    /// this one is a no-op.
    pub fn rescale_to(&mut self, scale: u32) -> bool {
        if scale == self.price_scale {
            return true;
        }
        let widened: Option<Vec<i64>> = self
            .prices
            .iter()
            .map(|mantissa| widen(*mantissa, self.price_scale, scale))
            .collect();
        let Some(widened) = widened else {
            return false;
        };
        self.prices = widened;
        self.price_scale = scale;
        true
    }

    /// Sort the series ascending by timestamp, keeping row order among equal
    /// instants.
    pub fn sort_by_timestamp(&mut self) {
        if self.timestamps.windows(2).all(|pair| pair[0] <= pair[1]) {
            return;
        }
        let mut rows: Vec<(i64, i64)> = self
            .timestamps
            .iter()
            .copied()
            .zip(self.prices.iter().copied())
            .collect();
        rows.sort_by_key(|(ts, _)| *ts);
        for (at, (ts, mantissa)) in rows.into_iter().enumerate() {
            self.timestamps[at] = ts;
            self.prices[at] = mantissa;
        }
    }
}

/// A borrowed window onto tick columns: the whole series, or one range of it.
#[derive(Debug, Clone, Copy)]
pub struct TickSlice<'a> {
    timestamps: &'a [i64],
    prices: &'a [i64],
    price_scale: u32,
    symbol: Option<&'a Symbol>,
}

impl<'a> TickSlice<'a> {
    /// A slice from raw parts.
    ///
    /// # Panics
    ///
    /// Panics when the columns disagree on length.
    #[must_use]
    pub fn from_parts(
        timestamps: &'a [i64],
        prices: &'a [i64],
        price_scale: u32,
        symbol: Option<&'a Symbol>,
    ) -> Self {
        assert_eq!(
            timestamps.len(),
            prices.len(),
            "tick columns must have one price per timestamp"
        );
        Self {
            timestamps,
            prices,
            price_scale,
            symbol,
        }
    }

    /// An empty slice.
    #[must_use]
    pub const fn empty() -> Self {
        Self {
            timestamps: &[],
            prices: &[],
            price_scale: 0,
            symbol: None,
        }
    }

    /// How many ticks the slice holds.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.timestamps.len()
    }

    /// Whether the slice holds no tick.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.timestamps.is_empty()
    }

    /// The timestamp column.
    #[must_use]
    pub const fn timestamps(&self) -> &'a [i64] {
        self.timestamps
    }

    /// The price mantissa column, at [`Self::price_scale`].
    #[must_use]
    pub const fn mantissas(&self) -> &'a [i64] {
        self.prices
    }

    /// The decimal scale of the price column.
    #[must_use]
    pub const fn price_scale(&self) -> u32 {
        self.price_scale
    }

    /// The instrument the series carries, if any.
    #[must_use]
    pub const fn symbol(&self) -> Option<&'a Symbol> {
        self.symbol
    }

    /// The timestamp at `index`.
    #[must_use]
    pub const fn timestamp(&self, index: usize) -> i64 {
        self.timestamps[index]
    }

    /// The price mantissa at `index` — the comparing form, one scale per
    /// series.
    #[must_use]
    pub const fn mantissa(&self, index: usize) -> i64 {
        self.prices[index]
    }

    /// The price at `index`.
    ///
    /// `None` only for a mantissa that is not a valid price (zero or negative),
    /// which a series written from parsed ticks never holds: a corrupt entry
    /// then drops that one item instead of failing the read.
    #[must_use]
    pub fn price(&self, index: usize) -> Option<Price> {
        self.price_of(self.prices[index])
    }

    /// The [`Price`] a mantissa of this series names, if it is one.
    ///
    /// `None` for a mantissa that is not a positive price and for a scale
    /// `Decimal` cannot express, which a series this crate wrote never carries:
    /// [`crate::tick_archive`] refuses such a header, and this stays off the
    /// panicking constructor so a hand-built slice cannot panic a reader either.
    #[must_use]
    pub fn price_of(&self, mantissa: i64) -> Option<Price> {
        // `normalize` strips the zeros widening added, so a price reads as the
        // value it is rather than as the widest scale of its series.
        let decimal =
            Decimal::try_from_i128_with_scale(i128::from(mantissa), self.price_scale).ok()?;
        Price::new(decimal.normalize()).ok()
    }

    /// The tick at `index`, in row shape.
    ///
    /// `None` past the end, which is how a source's iterator ends.
    #[must_use]
    pub fn tick(&self, index: usize) -> Option<Tick> {
        let nanos = *self.timestamps.get(index)?;
        Some(Tick::new(
            self.symbol?.clone(),
            crate::tick::Timestamp::from_nanosecond(i128::from(nanos)).ok()?,
            self.price(index)?,
        ))
    }

    /// The first index whose timestamp is not less than `ts`.
    ///
    /// Assumes ascending timestamps, which every series this crate builds holds;
    /// on an unsorted slice the answer is meaningless rather than a panic.
    #[must_use]
    pub fn partition_point(&self, ts: i64) -> usize {
        self.timestamps.partition_point(|at| *at < ts)
    }

    /// A window of the same series.
    ///
    /// # Panics
    ///
    /// Panics when `from > to` or `to > len`.
    #[must_use]
    pub fn range(&self, from: usize, to: usize) -> Self {
        Self {
            timestamps: &self.timestamps[from..to],
            prices: &self.prices[from..to],
            price_scale: self.price_scale,
            symbol: self.symbol,
        }
    }

    /// The first `len` ticks, or the whole slice when `len` exceeds it.
    #[must_use]
    pub fn prefix(&self, len: usize) -> Self {
        self.range(0, len.min(self.len()))
    }
}

/// `mantissa` moved from `from` to `to` decimal places, or `None` when that is
/// lossy or out of range.
///
/// Widening multiplies by a power of ten, which is exact for every integer that
/// still fits an `i64`; narrowing would round, so it is refused.
#[must_use]
pub(crate) fn widen(mantissa: i64, from: u32, to: u32) -> Option<i64> {
    if from == to {
        return Some(mantissa);
    }
    if from > to {
        return None;
    }
    let factor = 10i64.checked_pow(to - from)?;
    mantissa.checked_mul(factor)
}

#[cfg(test)]
mod tests {
    use rust_decimal::Decimal;
    use rust_decimal_macros::dec;

    use super::{ColumnError, TickColumns, TickSlice, widen};

    fn symbol(name: &str) -> crate::tick::Symbol {
        crate::tick::Symbol::new(name).expect("a valid symbol")
    }

    #[test]
    fn a_series_widens_to_its_widest_scale() {
        let columns = TickColumns::from_rows(
            [
                (0, dec!(25_912.9)),
                (1, dec!(25_912.955)),
                (2, dec!(25_913)),
            ],
            None,
        )
        .expect("rows fit");
        assert_eq!(columns.price_scale(), 3);
        let slice = columns.as_slice();
        assert_eq!(slice.mantissa(0), 25_912_900);
        assert_eq!(slice.mantissa(1), 25_912_955);
        assert_eq!(slice.mantissa(2), 25_913_000);
        assert_eq!(slice.price(1).expect("valid").value(), dec!(25_912.955));
    }

    #[test]
    fn widening_is_exact_and_refuses_to_narrow() {
        assert_eq!(widen(12, 0, 2), Some(1_200));
        assert_eq!(widen(12, 2, 2), Some(12));
        assert_eq!(widen(12, 3, 2), None);
        assert_eq!(widen(i64::MAX, 0, 1), None);
    }

    #[test]
    fn rows_of_two_instruments_are_refused() {
        let tick = |name: &str| {
            crate::tick::Tick::new(
                symbol(name),
                crate::tick::Timestamp::from_second(1).expect("a second inside the jiff range"),
                crate::tick::Price::new(dec!(100)).expect("a positive price"),
            )
        };
        let error = TickColumns::from_ticks([tick("ES"), tick("NQ")])
            .expect_err("one series holds one instrument");
        assert!(error.to_string().contains("NQ"), "{error}");
    }

    #[test]
    fn a_wide_price_names_itself_and_the_row_it_displaced() {
        // One price written with 28 places sets the series scale, and an
        // ordinary price cannot reach it: the message has to name both, or a
        // user greps the file for the innocent value.
        let wide = "0.0000000000000000000000000001"
            .parse::<Decimal>()
            .expect("a decimal");
        let error = TickColumns::from_rows([(0, dec!(100)), (1, wide)], None)
            .expect_err("a price of 100 cannot reach scale 28");
        assert!(matches!(error, ColumnError::Overflow { scale: 28, .. }));
        let message = error.to_string();
        assert!(message.contains("100"), "{message}");
        assert!(
            message.contains("0.0000000000000000000000000001"),
            "{message}"
        );
    }

    #[test]
    fn a_price_that_does_not_fit_is_refused() {
        let rows = [(0, Decimal::new(i64::MAX, 0)), (1, dec!(0.5))];
        assert!(TickColumns::from_rows(rows, None).is_err());
    }

    #[test]
    fn a_row_shaped_tick_becomes_columns() {
        let ticks = [crate::tick::Tick::new(
            symbol("ES"),
            crate::tick::Timestamp::from_second(60).expect("a second inside the jiff range"),
            crate::tick::Price::new(dec!(100.5)).expect("a positive price"),
        )];
        let columns = TickColumns::from_ticks(ticks).expect("a representable price");
        assert_eq!(columns.len(), 1);
        assert_eq!(
            columns.symbol().map(ToString::to_string).as_deref(),
            Some("ES")
        );
        assert_eq!(columns.as_slice().timestamp(0), 60_000_000_000);
        assert_eq!(
            columns.as_slice().price(0).expect("valid").value(),
            dec!(100.5)
        );
    }

    #[test]
    fn a_slice_range_keeps_the_columns_in_step() {
        let columns = TickColumns::from_rows([(10, dec!(1)), (20, dec!(2)), (30, dec!(3))], None)
            .expect("rows fit");
        let slice = columns.as_slice();
        let range = slice.range(1, 3);
        assert_eq!(range.len(), 2);
        assert_eq!(range.timestamp(1), 30);
        assert_eq!(range.mantissa(1), 3);
        assert_eq!(range.partition_point(20), 0);
        assert_eq!(slice.prefix(2).len(), 2);
        assert_eq!(slice.prefix(99).len(), 3);
    }

    #[test]
    fn sorting_keeps_equal_instants_in_row_order() {
        let mut columns =
            TickColumns::from_rows([(20, dec!(1)), (10, dec!(2)), (20, dec!(3))], None)
                .expect("rows fit");
        columns.sort_by_timestamp();
        let slice = columns.as_slice();
        assert_eq!(slice.timestamps(), &[10, 20, 20]);
        assert_eq!(slice.mantissas(), &[2, 1, 3]);
        let borrowed = TickSlice::from_parts(slice.timestamps(), slice.mantissas(), 0, None);
        assert_eq!(borrowed.len(), 3);
    }
}
