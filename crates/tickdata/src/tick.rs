//! The tick shape shared by every source and every language binding.

pub use jiff::Timestamp;
use rust_decimal::{Decimal, prelude::ToPrimitive};

/// Decimal places a `f64` tick value is rounded to.
///
/// `f64` cannot hold 0.1 exactly; `Decimal::from_f64_retain` would keep the
/// binary tail (28 digits of it) and every bar would carry a different scale.
/// Rounding to eight places gives 0.1 back and keeps crypto quotes that use
/// them.  A source that parses text into a [`Decimal`] never goes through here.
pub const TICK_SCALE_DP: u32 = 8;

/// A tick value the crate's own types refuse.
#[derive(Debug, Clone, PartialEq, Eq, derive_more::Display)]
pub enum ValueError {
    /// A price at or below zero.
    #[display("price must be positive, got {_0}")]
    Price(Decimal),

    /// A negative quantity.
    #[display("quantity must not be negative, got {_0}")]
    Quantity(Decimal),

    /// An empty symbol, or one containing whitespace.
    #[display("symbol must not be empty or contain whitespace, got {_0:?}")]
    Symbol(String),
}

/// Instrument identifier as the source spells it.
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    Hash,
    PartialOrd,
    Ord,
    serde::Serialize,
    serde::Deserialize,
    derive_more::Display,
)]
#[serde(try_from = "String", into = "String")]
#[display("{_0}")]
pub struct Symbol(String);

impl Symbol {
    /// Wrap an instrument identifier.
    ///
    /// # Errors
    ///
    /// [`ValueError::Symbol`] when `symbol` is empty or contains whitespace.
    pub fn new(symbol: impl Into<String>) -> Result<Self, ValueError> {
        let symbol = symbol.into();
        if symbol.is_empty() || symbol.chars().any(char::is_whitespace) {
            return Err(ValueError::Symbol(symbol));
        }
        Ok(Self(symbol))
    }

    /// Borrow the identifier.
    #[must_use]
    pub const fn as_str(&self) -> &str {
        self.0.as_str()
    }
}

impl TryFrom<String> for Symbol {
    type Error = ValueError;

    fn try_from(symbol: String) -> Result<Self, Self::Error> {
        Self::new(symbol)
    }
}

impl From<Symbol> for String {
    fn from(symbol: Symbol) -> Self {
        symbol.0
    }
}

/// A strictly positive price in the source's quote currency.
///
/// A decimal, not a float: a source that parses `98 000.123456789` keeps every
/// digit it read, and the bar built from it keeps the same one.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    serde::Serialize,
    serde::Deserialize,
    derive_more::Display,
)]
#[serde(try_from = "Decimal", into = "Decimal")]
#[display("{_0}")]
pub struct Price(Decimal);

impl Price {
    /// Wrap a strictly positive decimal price.
    ///
    /// # Errors
    ///
    /// [`ValueError::Price`] when `price` is zero or negative.
    pub fn new(price: Decimal) -> Result<Self, ValueError> {
        if price <= Decimal::ZERO {
            return Err(ValueError::Price(price));
        }
        Ok(Self(price))
    }

    /// A `f64` price as a decimal at [`TICK_SCALE_DP`] places.
    ///
    /// `None` for a value `Decimal` cannot hold (a NaN or an infinity), or one
    /// that is zero or negative.  The bridge exists for feeds and test data
    /// that compute in `f64`; a parsed text price should reach [`Price::new`]
    /// directly.
    #[must_use]
    pub fn from_f64(price: f64) -> Option<Self> {
        let decimal = Decimal::from_f64_retain(price)?.round_dp(TICK_SCALE_DP);
        Self::new(decimal).ok()
    }

    /// The decimal price.
    #[must_use]
    pub const fn value(self) -> Decimal {
        self.0
    }

    /// The price as a `f64`.
    ///
    /// Loses the digits a `f64` cannot hold; for rendering, not for computing.
    #[must_use]
    pub fn as_f64(self) -> f64 {
        self.0.to_f64().unwrap_or(f64::NAN)
    }
}

/// A non-negative traded quantity: a tick's size, a bar's volume.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    serde::Serialize,
    serde::Deserialize,
    derive_more::Display,
)]
#[serde(try_from = "Decimal", into = "Decimal")]
#[display("{_0}")]
pub struct Quantity(Decimal);

impl Quantity {
    /// Wrap a decimal quantity.
    ///
    /// # Errors
    ///
    /// [`ValueError::Quantity`] when `quantity` is negative.
    pub fn new(quantity: Decimal) -> Result<Self, ValueError> {
        if quantity < Decimal::ZERO {
            return Err(ValueError::Quantity(quantity));
        }
        Ok(Self(quantity))
    }

    /// A `f64` quantity as a decimal at [`TICK_SCALE_DP`] places.
    ///
    /// `None` for a value `Decimal` cannot hold (a NaN or an infinity), or one
    /// that is negative.
    #[must_use]
    pub fn from_f64(quantity: f64) -> Option<Self> {
        let decimal = Decimal::from_f64_retain(quantity)?.round_dp(TICK_SCALE_DP);
        Self::new(decimal).ok()
    }

    /// The decimal quantity.
    #[must_use]
    pub const fn value(self) -> Decimal {
        self.0
    }

    /// Nothing traded.
    #[must_use]
    pub const fn zero() -> Self {
        Self(Decimal::ZERO)
    }

    /// The quantity as a `f64`.
    ///
    /// Loses the digits a `f64` cannot hold; for rendering, not for computing.
    #[must_use]
    pub fn as_f64(self) -> f64 {
        self.0.to_f64().unwrap_or(f64::NAN)
    }

    /// Whether nothing traded.
    #[must_use]
    pub const fn is_zero(self) -> bool {
        self.0.is_zero()
    }
}

impl Quantity {
    /// This quantity plus another, or `None` when the sum leaves the decimal
    /// range.
    ///
    /// Feeds sum these straight into bars, so a crafted value must be a reported
    /// error rather than a panic.
    #[must_use]
    pub fn checked_add(self, other: Self) -> Option<Self> {
        self.0
            .checked_add(other.0)
            .and_then(|sum| Self::new(sum).ok())
    }
}

impl TryFrom<Decimal> for Price {
    type Error = ValueError;

    fn try_from(price: Decimal) -> Result<Self, Self::Error> {
        Self::new(price)
    }
}

impl From<Price> for Decimal {
    fn from(price: Price) -> Self {
        price.0
    }
}

impl TryFrom<Decimal> for Quantity {
    type Error = ValueError;

    fn try_from(quantity: Decimal) -> Result<Self, Self::Error> {
        Self::new(quantity)
    }
}

impl From<Quantity> for Decimal {
    fn from(quantity: Quantity) -> Self {
        quantity.0
    }
}

/// Which side of the book a tick printed on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, derive_more::Display)]
pub enum Side {
    /// A buy, or the ask side of a quote.
    #[display("buy")]
    Buy,
    /// A sell, or the bid side of a quote.
    #[display("sell")]
    Sell,
}

impl Side {
    /// The name the side is written by.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Buy => "buy",
            Self::Sell => "sell",
        }
    }
}

impl std::str::FromStr for Side {
    type Err = UnknownSide;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        match text.trim().to_ascii_lowercase().as_str() {
            "buy" | "b" | "bid" => Ok(Self::Buy),
            "sell" | "s" | "ask" => Ok(Self::Sell),
            _ => Err(UnknownSide(text.to_owned())),
        }
    }
}

impl serde::Serialize for Side {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> serde::Deserialize<'de> for Side {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let text = <String as serde::Deserialize>::deserialize(deserializer)?;
        text.parse().map_err(serde::de::Error::custom)
    }
}

/// A side a source could not read.
#[derive(Debug, Clone, PartialEq, Eq, derive_more::Display)]
#[display("unknown side {_0:?} (expected `buy`, `sell`, `bid` or `ask`)")]
pub struct UnknownSide(String);

impl std::error::Error for UnknownSide {}

impl std::error::Error for ValueError {}

/// One market event: instrument, time, price, size, side.
///
/// `timestamp` is an absolute instant, serialized as an RFC 3339 string in
/// every binding. The source that produced the tick is not part of the value;
/// the caller reads it from [`TickSource::name`](crate::TickSource::name).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Tick {
    /// Instrument.
    pub symbol: Symbol,
    /// Event time.
    pub timestamp: Timestamp,
    /// Price.
    pub price: Price,
    /// Traded quantity.
    pub size: Quantity,
    /// Which side printed, when the source says.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub side: Option<Side>,
}

impl Tick {
    /// Build a tick that names no side.
    ///
    /// [`Tick::with_side`] adds one.
    #[must_use]
    pub const fn new(symbol: Symbol, timestamp: Timestamp, price: Price, size: Quantity) -> Self {
        Self {
            symbol,
            timestamp,
            price,
            size,
            side: None,
        }
    }

    /// Name the side this tick printed on.
    #[must_use]
    pub const fn with_side(mut self, side: Side) -> Self {
        self.side = Some(side);
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_float_price_lands_on_eight_decimal_places() {
        let price = Price::from_f64(0.1).expect("a finite price");
        assert_eq!(price.value(), Decimal::new(10_000_000, 8));
        assert_eq!(price.as_f64(), 0.1);
    }

    #[test]
    fn a_text_price_keeps_every_digit() {
        let price =
            Price::new("98000.123456789".parse().expect("a decimal")).expect("a positive price");
        assert_eq!(price.to_string(), "98000.123456789");
    }

    #[test]
    fn a_nan_price_is_not_a_price() {
        assert!(Price::from_f64(f64::NAN).is_none());
        assert!(Quantity::from_f64(f64::INFINITY).is_none());
        assert!(Price::from_f64(0.0).is_none());
        assert!(Price::from_f64(-1.0).is_none());
        assert!(Quantity::from_f64(-1.0).is_none());
    }

    #[test]
    fn a_zero_price_and_a_negative_quantity_are_refused() {
        assert!(Price::new(Decimal::ZERO).is_err());
        assert!(Quantity::new(Decimal::new(-1, 0)).is_err());
        assert!(Symbol::new("ES 1").is_err());
        assert!(Symbol::new("").is_err());
    }

    #[test]
    fn a_side_reads_its_short_and_long_spellings() {
        assert_eq!("buy".parse::<Side>(), Ok(Side::Buy));
        assert_eq!("B".parse::<Side>(), Ok(Side::Buy));
        assert_eq!("Bid".parse::<Side>(), Ok(Side::Buy));
        assert_eq!("sell".parse::<Side>(), Ok(Side::Sell));
        assert_eq!("ASK".parse::<Side>(), Ok(Side::Sell));
        assert!("sideways".parse::<Side>().is_err());
    }

    #[test]
    fn a_side_parses_every_spelling_but_writes_buy_and_sell() {
        assert_eq!(
            serde_json::to_string(&Side::Buy).expect("a serializable side"),
            "\"buy\""
        );
        assert_eq!(
            serde_json::from_str::<Side>("\"Bid\"").expect("a readable side"),
            Side::Buy
        );
    }

    #[test]
    fn a_tick_without_a_side_serializes_without_the_key() {
        let tick = Tick::new(
            Symbol::new("ES").expect("a valid symbol"),
            Timestamp::from_second(0).expect("a second inside the jiff range"),
            Price::new(Decimal::new(100, 0)).expect("a positive price"),
            Quantity::new(Decimal::new(2, 0)).expect("a non-negative quantity"),
        );
        let json = serde_json::to_string(&tick).expect("a serializable tick");
        assert!(!json.contains("side"), "{json}");

        let json = serde_json::to_string(&tick.with_side(Side::Buy)).expect("a serializable tick");
        assert!(json.contains("\"side\":\"buy\""), "{json}");
    }
}
