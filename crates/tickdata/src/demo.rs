//! Deterministic demo source, useful for smoke tests and for wiring the CLI,
//! the Python bindings and the Emacs module before a real feed exists.
//!
//! Options, all optional:
//!
//! | Key | Type | Default | Meaning |
//! |---|---|---|---|
//! | `symbol` | string | `"DEMO"` | instrument identifier |
//! | `count` | integer | `5` | number of ticks, then end of stream |
//! | `interval_ms` | integer | `1000` | spacing between ticks |
//! | `start` | RFC 3339 string | `2024-01-01T00:00:00Z` | first timestamp |
//! | `start_price` | number | `100.0` | first price |
//! | `step` | number | `0.25` | price change per tick |
//! | `size` | number | `1.0` | constant size |

use jiff::Timestamp;

use crate::{Price, Quantity, SourceError, Symbol, Tick, TickSource, config::SourceConfig, option};

/// Kind name used in a `kind = "..."` config entry.
pub const KIND: &str = "demo";

const KNOWN_OPTIONS: &[&str] = &[
    "symbol",
    "count",
    "interval_ms",
    "start",
    "start_price",
    "step",
    "size",
];

/// Synthetic, deterministic tick stream.
#[derive(Debug, Clone)]
pub struct DemoSource {
    name: String,
    symbol: Symbol,
    start_ms: i64,
    interval_ms: i64,
    price: Price,
    step: f64,
    size: Quantity,
    remaining: usize,
    emitted: usize,
}

impl DemoSource {
    /// Build the source from its config entry.
    ///
    /// # Errors
    ///
    /// Returns [`SourceError::InvalidOption`] when an option has a type or a
    /// value the demo source cannot use.
    pub fn from_config(name: &str, config: &SourceConfig) -> Result<Self, SourceError> {
        option::reject_unknown(config, KNOWN_OPTIONS)?;

        let symbol = option::string(config, "symbol")?.unwrap_or("DEMO");
        let count = option::unsigned(config, "count", 5)?;
        let interval_ms = option::integer(config, "interval_ms", 1000)?;
        if interval_ms < 0 {
            return Err(SourceError::invalid_option(
                "interval_ms",
                "expected a non-negative integer",
            ));
        }
        let step = option::number(config, "step", 0.25)?;
        let price =
            Price::from_f64(option::number(config, "start_price", 100.0)?).ok_or_else(|| {
                SourceError::invalid_option("start_price", "expected a finite number")
            })?;
        let size = Quantity::from_f64(option::number(config, "size", 1.0)?)
            .ok_or_else(|| SourceError::invalid_option("size", "expected a finite number"))?;
        let start_ms = match option::string(config, "start")? {
            None => 1_704_067_200_000,
            Some(text) => text
                .parse::<Timestamp>()
                .map_err(|error| SourceError::invalid_option("start", error.to_string()))?
                .as_millisecond(),
        };

        Ok(Self {
            name: name.to_owned(),
            symbol: Symbol::new(symbol),
            start_ms,
            interval_ms,
            price,
            step,
            size,
            remaining: count,
            emitted: 0,
        })
    }
}

impl TickSource for DemoSource {
    fn name(&self) -> &str {
        &self.name
    }
}

impl Iterator for DemoSource {
    type Item = Result<Tick, SourceError>;

    fn next(&mut self) -> Option<Self::Item> {
        self.advance().transpose()
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.remaining, Some(self.remaining))
    }
}

impl DemoSource {
    fn advance(&mut self) -> Result<Option<Tick>, SourceError> {
        if self.remaining == 0 {
            return Ok(None);
        }

        // Counts and intervals come from a config file a user writes; a value
        // beyond i64 is rejected here instead of wrapping into a past timestamp.
        let offset = i64::try_from(self.emitted)
            .ok()
            .and_then(|emitted| emitted.checked_mul(self.interval_ms))
            .ok_or_else(|| {
                SourceError::invalid_option("interval_ms", "timestamp range exceeded")
            })?;
        let timestamp = self
            .start_ms
            .checked_add(offset)
            .and_then(|millisecond| Timestamp::from_millisecond(millisecond).ok())
            .ok_or_else(|| SourceError::invalid_option("count", "timestamp range exceeded"))?;

        let tick = Tick::new(self.symbol.clone(), timestamp, self.price, self.size);
        self.remaining -= 1;
        self.emitted += 1;
        self.price = Price::from_f64(self.price.as_f64() + self.step).ok_or_else(|| {
            SourceError::invalid_option("count", "price leaves the decimal range")
        })?;
        Ok(Some(tick))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;

    #[test]
    fn unknown_options_are_rejected() {
        let config =
            Config::parse("[sources.demo]\nkind = \"demo\"\nsymbl = \"ES\"\n").expect("parse");
        let Err(error) = config.build_source("demo") else {
            panic!("a typo must not be ignored");
        };

        assert!(matches!(
            error,
            crate::ConfigError::Source(SourceError::InvalidOption { name, .. }) if name == "symbl"
        ));
    }

    #[test]
    fn a_negative_interval_is_rejected() {
        let config =
            Config::parse("[sources.demo]\nkind = \"demo\"\ninterval_ms = -1\n").expect("parse");
        let Err(error) = config.build_source("demo") else {
            panic!("a negative interval must not be accepted");
        };

        assert!(matches!(
            error,
            crate::ConfigError::Source(SourceError::InvalidOption { name, .. }) if name == "interval_ms"
        ));
    }
}
