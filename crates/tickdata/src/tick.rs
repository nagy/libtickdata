//! The one tick shape shared by every source and every language binding.

pub use jiff::Timestamp;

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
#[serde(transparent)]
#[display("{_0}")]
pub struct Symbol(String);

impl Symbol {
    /// Wrap an instrument identifier.
    #[must_use]
    pub fn new(symbol: impl Into<String>) -> Self {
        Self(symbol.into())
    }

    /// Borrow the identifier.
    #[must_use]
    pub const fn as_str(&self) -> &str {
        self.0.as_str()
    }
}

/// Price in the source's quote currency.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    PartialOrd,
    serde::Serialize,
    serde::Deserialize,
    derive_more::Display,
)]
#[serde(transparent)]
#[display("{_0}")]
pub struct Price(f64);

impl Price {
    /// Wrap a price.
    #[must_use]
    pub const fn new(price: f64) -> Self {
        Self(price)
    }

    /// Unwrap the price.
    #[must_use]
    pub const fn as_f64(self) -> f64 {
        self.0
    }
}

/// Traded quantity in the source's unit.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    PartialOrd,
    serde::Serialize,
    serde::Deserialize,
    derive_more::Display,
)]
#[serde(transparent)]
#[display("{_0}")]
pub struct Size(f64);

impl Size {
    /// Wrap a quantity.
    #[must_use]
    pub const fn new(size: f64) -> Self {
        Self(size)
    }

    /// Unwrap the quantity.
    #[must_use]
    pub const fn as_f64(self) -> f64 {
        self.0
    }
}

/// One market event: instrument, time, price, size.
///
/// `timestamp` is an absolute instant, serialized as an RFC 3339 string in
/// every binding. The source that produced the tick is not part of the value;
/// the caller reads it from [`TickSource::name`](crate::TickSource::name).
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Tick {
    /// Instrument.
    pub symbol: Symbol,
    /// Event time.
    pub timestamp: Timestamp,
    /// Price.
    pub price: Price,
    /// Traded quantity.
    pub size: Size,
}

impl Tick {
    /// Build a tick.
    #[must_use]
    pub const fn new(symbol: Symbol, timestamp: Timestamp, price: Price, size: Size) -> Self {
        Self {
            symbol,
            timestamp,
            price,
            size,
        }
    }
}
