//! Python bindings for [`tickdata`].
//!
//! The extension module is named `tickdata`; `maturin` builds it from this
//! crate. Ticks arrive as `tickdata.Tick` objects with read-only attributes,
//! and the timestamp is an RFC 3339 string.

#![deny(unsafe_code)]

use std::path::Path;

use ::tickdata::{Config, ConfigError, Tick};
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
}

impl From<&Tick> for PyTick {
    fn from(tick: &Tick) -> Self {
        Self {
            symbol: tick.symbol.as_str().to_owned(),
            timestamp: tick.timestamp.to_string(),
            price: tick.price.as_f64(),
            size: tick.size.as_f64(),
        }
    }
}

#[pymethods]
impl PyTick {
    fn __repr__(&self) -> String {
        format!(
            "Tick(symbol={:?}, timestamp={:?}, price={}, size={})",
            self.symbol, self.timestamp, self.price, self.size
        )
    }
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
    module.add_function(wrap_pyfunction!(sources, module)?)?;
    module.add_function(wrap_pyfunction!(ticks, module)?)?;
    module.add_function(wrap_pyfunction!(version, module)?)?;
    Ok(())
}
