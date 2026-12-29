//! One tick interface over configurable tick data sources, plus the OHLCV bars
//! they aggregate into.
//!
//! A source definition names a *kind* and carries the rest of its table as
//! untyped options. This crate owns the config file and environment lookup, the
//! stable [`Tick`] shape, and the bar series a source produces. A kind owns how
//! its ticks are produced and how its input is parsed — [`demo`] synthesizes a
//! feed, [`feed`] reads CSV and Parquet files — so adding parser settings does
//! not change the interface every consumer uses.
//!
//! # Examples
//!
//! ```
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! use tickdata::Config;
//!
//! let config = Config::parse(
//!     r#"
//!     [sources.demo]
//!     kind = "demo"
//!     symbol = "ES"
//!     count = 2
//!     "#,
//! )?;
//!
//! let mut source = config.build_source("demo")?;
//! let tick = source
//!     .next()
//!     .transpose()?
//!     .expect("the demo source emits two ticks");
//! assert_eq!(tick.symbol.as_str(), "ES");
//! # Ok(())
//! # }
//! ```

#![deny(unsafe_code)]

pub mod bar;
pub mod bars;
pub mod config;
pub mod demo;
pub mod feed;
pub mod program_id;
pub mod source;
pub mod tick;
pub mod tick_column;
pub mod timeframe;

mod bar_archive;
mod cache;
mod date;
mod option;
mod series_load;
mod session;
mod shared_load;
mod tick_archive;

#[doc(inline)]
pub use bar::{
    BAR_SCALE_DP, BarError, OhlcvBar, aggregate, aggregate_bars, aggregate_columns, aggregate_slice,
};
#[doc(inline)]
pub use bars::{
    BarSeries, ExtentError, LoadError, TickSeries, bars_extent, bars_extent_result, load_bars,
    load_bars_as_of, load_bars_uncached, load_ticks, load_ticks_uncached,
};
#[doc(inline)]
pub use cache::cache_enabled;
#[doc(inline)]
pub use config::{Config, ConfigError, SourceConfig};
#[doc(inline)]
pub use date::{Date, date_of, is_weekend};
#[doc(inline)]
pub use feed::count_rows;
#[doc(inline)]
pub use rust_decimal::Decimal;
#[doc(inline)]
pub use source::{SourceError, TickSource};
#[doc(inline)]
pub use tick::{Price, Quantity, Symbol, TICK_SCALE_DP, Tick, Timestamp, ValueError};
#[doc(inline)]
pub use tick_column::{ColumnError, TickColumns, TickSlice};
#[doc(inline)]
pub use timeframe::{Timeframe, chain_sub_timeframe, parse_timeframe, timeframe_label};

/// Source kinds this crate can build.
pub const SOURCE_KINDS: &[&str] = &[demo::KIND, feed::KIND];
