//! Python bindings for [`tickdata`].
//!
//! The extension module is named `tickdata`; `maturin` builds it from this
//! crate. Ticks arrive as `tickdata.Tick` objects with read-only attributes,
//! bars as `tickdata.Bar` objects. Timestamps are RFC 3339 strings and bar
//! values are decimal strings, so a price stays exact; trailing zeros are
//! trimmed. `tickdata.extent` returns the cached edges of a series.

#![deny(unsafe_code)]

use std::path::Path;

use ::tickdata::{Config, ConfigError, OhlcvBar, Tick, bars_extent, load_bars, parse_timeframe};
use pyo3::{exceptions::PyRuntimeError, prelude::*};

/// One market tick.
#[pyclass(module = "tickdata", name = "Tick", frozen)]
#[derive(Debug, Clone)]
pub struct PyTick {
    /// Instrument identifier.
    #[pyo3(get)]
    symbol: String,
    /// Event time as an RFC 3339 string.
    #[pyo3(get)]
    timestamp: String,
    /// Price.
    #[pyo3(get)]
    price: f64,
    /// Traded quantity.
    #[pyo3(get)]
    size: f64,
    /// Which side printed, when the source says: `"buy"`, `"sell"` or `None`.
    #[pyo3(get)]
    side: Option<String>,
}

impl From<&Tick> for PyTick {
    fn from(tick: &Tick) -> Self {
        Self {
            symbol: tick.symbol.as_str().to_owned(),
            timestamp: tick.timestamp.to_string(),
            price: tick.price.as_f64(),
            size: tick.size.as_f64(),
            side: tick.side.map(|side| side.as_str().to_owned()),
        }
    }
}

#[pymethods]
impl PyTick {
    fn __repr__(&self) -> String {
        format!(
            "Tick(symbol={:?}, timestamp={:?}, price={}, size={}, side={:?})",
            self.symbol, self.timestamp, self.price, self.size, self.side
        )
    }
}

/// One OHLCV bar.
#[pyclass(module = "tickdata", name = "Bar", frozen)]
#[derive(Debug, Clone)]
pub struct PyBar {
    /// Instrument identifier.
    #[pyo3(get)]
    symbol: String,
    /// Bucket start as an RFC 3339 string.
    #[pyo3(get)]
    open_time: String,
    /// Bucket end as an RFC 3339 string.
    #[pyo3(get)]
    close_time: String,
    /// Opening price.
    #[pyo3(get)]
    open: String,
    /// Highest price.
    #[pyo3(get)]
    high: String,
    /// Lowest price.
    #[pyo3(get)]
    low: String,
    /// Closing price.
    #[pyo3(get)]
    close: String,
    /// Traded quantity.
    #[pyo3(get)]
    volume: String,
    /// Number of ticks in the bar.
    #[pyo3(get)]
    ticks: u64,
}

impl From<&OhlcvBar> for PyBar {
    fn from(bar: &OhlcvBar) -> Self {
        Self {
            symbol: bar.symbol.as_str().to_owned(),
            open_time: bar.ts_open.to_string(),
            close_time: bar.ts_close.to_string(),
            open: bar.open.value().normalize().to_string(),
            high: bar.high.value().normalize().to_string(),
            low: bar.low.value().normalize().to_string(),
            close: bar.close.value().normalize().to_string(),
            volume: bar.volume.value().normalize().to_string(),
            ticks: bar.tick_count,
        }
    }
}

#[pymethods]
impl PyBar {
    fn __repr__(&self) -> String {
        format!(
            "Bar(symbol={:?}, open_time={:?}, close_time={:?}, open={:?}, high={:?}, low={:?}, \
             close={:?}, volume={:?}, ticks={})",
            self.symbol,
            self.open_time,
            self.close_time,
            self.open,
            self.high,
            self.low,
            self.close,
            self.volume,
            self.ticks
        )
    }
}

/// Read the bars of one source.
///
/// `source` defaults to `TICKDATA_DEFAULT_SOURCE`, then to the first configured
/// source. `timeframe` is a count and a unit (`30s`, `1m`, `4h`, `1d`, `1w`) or
/// a label (`M15`, `H1`, `D1`, `W1`); `config` names a TOML file. The bar series
/// is served from the cache when one exists.
#[pyfunction]
#[pyo3(signature = (source = None, timeframe = "1m", config = None))]
#[allow(
    clippy::needless_pass_by_value,
    reason = "pyo3 converts arguments into the owned types its generated wrapper expects"
)]
fn bars(source: Option<String>, timeframe: &str, config: Option<String>) -> PyResult<Vec<PyBar>> {
    let config = load(config.as_deref())?;
    let name = config
        .select_source(source.as_deref())
        .map(str::to_owned)
        .ok_or_else(|| PyRuntimeError::new_err(ConfigError::NoSources.to_string()))?;
    let timeframe = parse_timeframe(timeframe).ok_or_else(|| {
        PyRuntimeError::new_err(format!(
            "invalid timeframe {timeframe:?} (expected e.g. `1m`, `M15`, `4h`, `1d`)"
        ))
    })?;
    let bars = load_bars(&config, &name, timeframe).map_err(runtime)?;
    Ok(bars.iter().map(PyBar::from).collect())
}

/// Return the cached open and close instants of one bar series.
///
/// `None` on a cache miss. `source` defaults to `TICKDATA_DEFAULT_SOURCE`, then
/// to the first configured source; `config` names a TOML file.
#[pyfunction]
#[pyo3(signature = (source = None, timeframe = "1m", config = None))]
#[allow(
    clippy::needless_pass_by_value,
    reason = "pyo3 converts arguments into the owned types its generated wrapper expects"
)]
fn extent(
    source: Option<String>,
    timeframe: &str,
    config: Option<String>,
) -> PyResult<Option<(String, String)>> {
    let config = load(config.as_deref())?;
    let name = config
        .select_source(source.as_deref())
        .map(str::to_owned)
        .ok_or_else(|| PyRuntimeError::new_err(ConfigError::NoSources.to_string()))?;
    if !config.sources.contains_key(&name) {
        return Err(runtime(ConfigError::UnknownSource { name }));
    }
    let timeframe = parse_timeframe(timeframe).ok_or_else(|| {
        PyRuntimeError::new_err(format!(
            "invalid timeframe {timeframe:?} (expected e.g. `1m`, `M15`, `4h`, `1d`)"
        ))
    })?;
    let extent = bars_extent(&config, &name, timeframe)
        .map(|(open, close)| (open.to_string(), close.to_string()));
    Ok(extent)
}

/// List the configured tick source names.
#[pyfunction]
#[pyo3(signature = (config = None))]
#[allow(
    clippy::needless_pass_by_value,
    reason = "pyo3 converts arguments into the owned types its generated wrapper expects"
)]
fn sources(config: Option<String>) -> PyResult<Vec<String>> {
    let config = load(config.as_deref())?;
    Ok(config.sources.keys().cloned().collect())
}

/// Read ticks from one source.
///
/// `source` defaults to `TICKDATA_DEFAULT_SOURCE`, then to the first configured
/// source. `limit` stops early; `config` names a TOML file.
#[pyfunction]
#[pyo3(signature = (source = None, limit = None, config = None))]
#[allow(
    clippy::needless_pass_by_value,
    reason = "pyo3 converts arguments into the owned types its generated wrapper expects"
)]
fn ticks(
    source: Option<String>,
    limit: Option<usize>,
    config: Option<String>,
) -> PyResult<Vec<PyTick>> {
    let config = load(config.as_deref())?;
    let name = config
        .select_source(source.as_deref())
        .map(str::to_owned)
        .ok_or_else(|| PyRuntimeError::new_err(ConfigError::NoSources.to_string()))?;

    let source = config.build_source(&name).map_err(runtime)?;
    let ticks = source
        .take(limit.unwrap_or(usize::MAX))
        .collect::<Result<Vec<_>, _>>()
        .map_err(runtime)?;
    Ok(ticks.iter().map(PyTick::from).collect())
}

/// Return the crate version.
#[pyfunction]
const fn version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}

fn load(path: Option<&str>) -> PyResult<Config> {
    Config::load_from(path.map(Path::new)).map_err(runtime)
}

fn runtime(error: impl std::fmt::Display) -> PyErr {
    PyRuntimeError::new_err(error.to_string())
}

#[pymodule]
fn tickdata(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add("__version__", env!("CARGO_PKG_VERSION"))?;
    module.add_class::<PyTick>()?;
    module.add_class::<PyBar>()?;
    module.add_function(wrap_pyfunction!(sources, module)?)?;
    module.add_function(wrap_pyfunction!(ticks, module)?)?;
    module.add_function(wrap_pyfunction!(bars, module)?)?;
    module.add_function(wrap_pyfunction!(extent, module)?)?;
    module.add_function(wrap_pyfunction!(version, module)?)?;
    Ok(())
}
