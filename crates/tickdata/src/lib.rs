//! One tick interface over configurable tick data sources.
//!
//! A source definition names a *kind* and carries the rest of its table as
//! untyped options. This crate owns the config file and environment lookup and
//! the stable [`Tick`] shape; a kind owns how its ticks are produced and, later,
//! how its input is parsed. Adding parser settings therefore does not change
//! the interface every consumer uses.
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

pub mod config;
pub mod demo;
pub mod source;
pub mod tick;

#[doc(inline)]
pub use config::{Config, ConfigError, SourceConfig};
#[doc(inline)]
pub use source::{SourceError, TickSource};
#[doc(inline)]
pub use tick::{Price, Size, Symbol, Tick, Timestamp};

/// Source kinds this crate can build.
pub const SOURCE_KINDS: &[&str] = &[demo::KIND];
