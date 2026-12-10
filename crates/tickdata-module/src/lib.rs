//! Emacs dynamic module exposing the configured tickdata sources.
//!
//! The Lisp package `libtickdata.el` loads the compiled shared object and wraps
//! these functions. The module provides the feature `tickdata-module`.
//!
//! Returned ticks and bars are property lists:
//!
//! ```text
//! (:source "demo" :symbol "ES" :timestamp "2024-01-01T00:00:00Z"
//!  :price 100.0 :size 1.0)
//!
//! (:source "demo" :symbol "ES" :open-time "2024-01-01T00:00:00Z"
//!  :close-time "2024-01-01T00:01:00Z" :open "100.00000" :high "114.75000"
//!  :low "100.00000" :close "114.75000" :volume "60.00000" :ticks 60)
//! ```
//!
//! Failures signal the built-in `error` condition; `libtickdata.el` catches it
//! and re-signals its own `libtickdata-error` with the same message.

#![deny(unsafe_code)]

use std::fmt::Display;

use emacs::{Env, IntoLisp, Result, Value, defun};
use tickdata::{Config, OhlcvBar, Tick};

emacs::plugin_is_GPL_compatible!();

#[emacs::module(name = "tickdata-module")]
#[allow(
    clippy::missing_const_for_fn,
    clippy::unnecessary_wraps,
    reason = "the module macro requires a `fn(&Env) -> Result<()>` initializer"
)]
fn init(_: &Env) -> Result<()> {
    Ok(())
}

/// List the configured tick source names.
#[defun]
#[allow(
    clippy::needless_pass_by_value,
    reason = "the defun macro passes owned values; a borrowed signature would not match its \
              conversion"
)]
fn sources(env: &Env, config: Option<String>) -> Result<Value<'_>> {
    let config = match load(config.as_deref()) {
        Ok(config) => config,
        Err(error) => return signal(env, error),
    };

    let mut names = Vec::with_capacity(config.sources.len());
    for name in config.sources.keys() {
        names.push(name.as_str().into_lisp(env)?);
    }
    env.list(&names)
}

/// Read ticks from one source as a list of property lists.
#[defun]
#[allow(
    clippy::needless_pass_by_value,
    reason = "the defun macro passes owned values; a borrowed signature would not match its \
              conversion"
)]
fn ticks(
    env: &Env,
    source: Option<String>,
    limit: Option<i64>,
    config: Option<String>,
) -> Result<Value<'_>> {
    let config = match load(config.as_deref()) {
        Ok(config) => config,
        Err(error) => return signal(env, error),
    };

    let Some(name) = config.select_source(source.as_deref()).map(str::to_owned) else {
        return signal(env, tickdata::ConfigError::NoSources);
    };

    let limit = match limit {
        None => None,
        Some(limit) => match usize::try_from(limit) {
            Ok(limit) => Some(limit),
            Err(_) => return signal(env, format!("limit must be non-negative, got {limit}")),
        },
    };

    let tick_source = match config.build_source(&name) {
        Ok(source) => source,
        Err(error) => return signal(env, error),
    };
    let ticks = match tick_source
        .take(limit.unwrap_or(usize::MAX))
        .collect::<std::result::Result<Vec<_>, _>>()
    {
        Ok(ticks) => ticks,
        Err(error) => return signal(env, error),
    };

    let mut values = Vec::with_capacity(ticks.len());
    for tick in &ticks {
        values.push(tick_plist(env, &name, tick)?);
    }
    env.list(&values)
}

/// Read bars from one source as a list of property lists.
#[defun]
#[allow(
    clippy::needless_pass_by_value,
    reason = "the defun macro passes owned values; a borrowed signature would not match its \
              conversion"
)]
fn bars(
    env: &Env,
    source: Option<String>,
    timeframe: Option<String>,
    config: Option<String>,
) -> Result<Value<'_>> {
    let config = match load(config.as_deref()) {
        Ok(config) => config,
        Err(error) => return signal(env, error),
    };

    let Some(name) = config.select_source(source.as_deref()).map(str::to_owned) else {
        return signal(env, tickdata::ConfigError::NoSources);
    };

    let text = timeframe.as_deref().unwrap_or("1m");
    let Some(timeframe) = tickdata::parse_timeframe(text) else {
        return signal(
            env,
            format!("invalid timeframe {text:?} (expected e.g. `1m`, `4h`, `1d`)"),
        );
    };

    let bars: Vec<OhlcvBar> = match tickdata::load_bars(&config, &name, timeframe) {
        Ok(bars) => bars,
        Err(error) => return signal(env, error),
    };

    let mut values = Vec::with_capacity(bars.len());
    for bar in &bars {
        values.push(bar_plist(env, &name, bar)?);
    }
    env.list(&values)
}

/// Return the module version.
#[defun]
#[allow(
    clippy::unnecessary_wraps,
    reason = "the defun macro expects the `Result` signature it uses to signal errors"
)]
fn version() -> Result<String> {
    Ok(env!("CARGO_PKG_VERSION").to_owned())
}

fn load(path: Option<&str>) -> std::result::Result<Config, tickdata::ConfigError> {
    Config::load_from(path.map(std::path::Path::new))
}

fn signal<T>(env: &Env, error: impl Display) -> Result<T> {
    env.signal("error", (error.to_string(),))
}

fn bar_plist<'e>(env: &'e Env, source: &str, bar: &OhlcvBar) -> Result<Value<'e>> {
    let values = vec![
        env.intern(":source")?,
        source.into_lisp(env)?,
        env.intern(":symbol")?,
        bar.symbol.as_str().into_lisp(env)?,
        env.intern(":open-time")?,
        rfc3339(bar.ts_open.nanos()).into_lisp(env)?,
        env.intern(":close-time")?,
        rfc3339(bar.ts_close.nanos()).into_lisp(env)?,
        env.intern(":open")?,
        bar.open.value().normalize().to_string().into_lisp(env)?,
        env.intern(":high")?,
        bar.high.value().normalize().to_string().into_lisp(env)?,
        env.intern(":low")?,
        bar.low.value().normalize().to_string().into_lisp(env)?,
        env.intern(":close")?,
        bar.close.value().normalize().to_string().into_lisp(env)?,
        env.intern(":volume")?,
        bar.volume.value().normalize().to_string().into_lisp(env)?,
        env.intern(":ticks")?,
        bar.tick_count.into_lisp(env)?,
    ];
    env.list(&values)
}

/// An instant in nanoseconds as an RFC 3339 string.
fn rfc3339(nanos: i64) -> String {
    tickdata::Timestamp::from_nanosecond(i128::from(nanos))
        .map_or_else(|_| nanos.to_string(), |instant| instant.to_string())
}

fn tick_plist<'e>(env: &'e Env, source: &str, tick: &Tick) -> Result<Value<'e>> {
    let values = vec![
        env.intern(":source")?,
        source.into_lisp(env)?,
        env.intern(":symbol")?,
        tick.symbol.as_str().into_lisp(env)?,
        env.intern(":timestamp")?,
        tick.timestamp.to_string().into_lisp(env)?,
        env.intern(":price")?,
        tick.price.as_f64().into_lisp(env)?,
        env.intern(":size")?,
        tick.size.as_f64().into_lisp(env)?,
    ];
    env.list(&values)
}
