# Python bindings

The pyo3 extension module is named `tickdata`. Build the wheel with
`nix build .#tickdata-py`; the wheel is at `result/dist/*.whl`. It uses the same
config file lookup, `TICKDATA_*` overrides, and Nix-store cache as the CLI.

```python
import tickdata

tickdata.sources()
tickdata.ticks("demo", 2)
tickdata.bars("demo", "5m")
tickdata.extent("demo", "5m")
tickdata.version()
```

## API

Every function accepts `config=None`, an optional path string to a TOML file.
`source=None` uses `TICKDATA_DEFAULT_SOURCE`, then the first configured source.

| Call | Returns |
|---|---|
| `sources(config=None)` | List of source names |
| `ticks(source=None, limit=None, config=None)` | List of `Tick` objects |
| `bars(source=None, timeframe="1m", config=None)` | List of `Bar` objects |
| `extent(source=None, timeframe="1m", config=None)` | `(open_time, close_time)` or `None` |
| `version()` | Module version string |

`tickdata.__version__` is also available.

`Tick` is frozen with attributes `symbol`, `timestamp` (RFC 3339 string), and
`price` (`float`). It has no size or side.

`Bar` is frozen with attributes:

- `symbol`
- `open_time`, `close_time` (RFC 3339 strings)
- `open`, `high`, `low`, `close`, `volume` (decimal strings, trailing zeros
  trimmed)
- `ticks` (integer tick count)

`volume` is always `"0"` because ticks carry no size.

`extent` is cache-only and returns `None` on any miss, including a disabled
cache, no Nix store, or no entry. There is no way from Python to distinguish
miss reasons; load `bars` to populate the cache.

All functions load their full result into a Python list; `ticks(limit=...)`
stops reading early. Errors raise `RuntimeError` with the underlying
configuration, timeframe, source, or load error message. Invalid timeframes and
negative limits are rejected. Timeframes use the same count-and-unit or label
forms as the CLI.
