# Configuration and sources

## Config file lookup

The first match wins:

1. `--config PATH` on the CLI (or the explicit `config` argument in a binding)
2. `TICKDATA_CONFIG`
3. `$XDG_CONFIG_HOME/tickdata/config.toml`
4. `$HOME/.config/tickdata/config.toml`

A relative `XDG_CONFIG_HOME` is ignored. A missing file at the default location
means an empty configuration. A missing file named explicitly by `--config` or
`TICKDATA_CONFIG` is an error. Environment variables are applied after the file
is read.

## File format

```toml
[sources.demo]
kind = "demo"
symbol = "ES"
count = 3
interval_ms = 1000

[sources.es]
kind = "files"
paths = ["/data/ES-2024-*.csv", "/data/ES-trades.parquet"]
symbol = "ES"
timestamp_unit = "ns"
```

Top-level keys other than `sources` are rejected. Each source needs `kind`;
every other key in its table is passed to that kind, and kinds reject unknown
options. A second symbol in one series is an error.

## Source kind: `demo`

A deterministic synthetic feed, useful for smoke tests and binding checks.

| Option | Default | Meaning |
|---|---|---|
| `symbol` | `"DEMO"` | Instrument identifier |
| `count` | `5` | Number of ticks, then end of stream |
| `interval_ms` | `1000` | Spacing between ticks |
| `start` | `2024-01-01T00:00:00Z` | First timestamp, RFC 3339 |
| `start_price` | `100.0` | First price |
| `step` | `0.25` | Price change per tick |

The generated price must stay positive for every tick; an invalid `step`,
`start_price`, or `symbol` is a configuration error.

## Source kind: `files`

Reads CSV and Parquet files, merges them, and serves one sorted series.

| Option | Meaning |
|---|---|
| `path` | One literal path or glob pattern |
| `paths` | Array of literal paths or glob patterns |
| `symbol` | Instrument for files without a symbol column; a file that carries a symbol must agree |
| `timestamp_unit` | Unit of a bare integer timestamp: `s`, `ms`, `us`, or `ns` (default `ns`); long spellings such as `seconds` are accepted |

At least one of `path` or `paths` is required. Globs may use `*`, `?`, and
`[`. A pattern matching nothing warns; a literal path must name a file. All
matched files together must yield at least one path. Duplicate paths across
patterns are dropped. Matches within a pattern are sorted; files are parsed in
parallel and the merge orders ticks by `(timestamp, file index)`, preserving
file order for equal timestamps.

### Columns

Both formats find columns by name, case-insensitively, using these aliases:

| Role | Accepted names |
|---|---|
| timestamp | `timestamp`, `time`, `ts`, `datetime`, `date` |
| price | `price`, `px`, `last` |
| symbol | `symbol`, `instrument`, `ticker` |

`price` and `timestamp` are required. A symbol column is optional only when the
source sets `symbol`; if both exist, they must agree. `size` and `side` columns
are read and dropped: a tick is the instant and the price, and bar volume is
zero.

- **CSV**: the header names the columns. Malformed rows are skipped with a
  warning and counted. A missing, wrong-schema, or zero-row file is skipped with
  a warning while another configured file loads; a set with no usable file is
  an error. A symbol disagreement is always fatal.
- **Parquet**: prices may be `float64`, `int64`, or `decimal128`; timestamps
  may be Arrow timestamps of any unit, or `int64` read in `timestamp_unit`.
  Nulls in required columns, and values that fail validation, are skipped with
  a warning and counted.

A timestamp may be RFC 3339 or a bare integer in `timestamp_unit`. The default
unit is nanoseconds. A bare integer smaller than
`100_000_000_000_000_000` warns once per process that `timestamp_unit` may be
needed.

A row is skipped, never wrapped, when its price is not strictly positive, its
symbol is empty or contains whitespace, a symbol field is missing, or the row
is otherwise unreadable. A file with neither a symbol column nor a `symbol`
option is an error. A row naming a different symbol fails the read rather than
being skipped.

## Environment variables

| Variable | Effect |
|---|---|
| `TICKDATA_CONFIG` | Config file path |
| `TICKDATA_SOURCES` | Comma-separated source names to keep; empty keeps all |
| `TICKDATA_DEFAULT_SOURCE` | Source used when none is named |
| `TICKDATA_SOURCE_<NAME>__KIND` | Set or create a source's kind |
| `TICKDATA_SOURCE_<NAME>__<OPTION>` | Set one source option as a string |
| `TICKDATA_DIGEST_STORE` | Directory holding content-digest stamps (default `$XDG_CACHE_HOME/tickdata/digest-stamps`, else `~/.cache/tickdata/digest-stamps`) |
| `TICKDATA_DISABLE_CACHE` | Any value disables the cache |

`<NAME>` is the configured source name upper-cased with every non-alphanumeric
character replaced by `_`. `<OPTION>` is the option name upper-cased, separated
from `<NAME>` by `__`. A source created only by the environment takes the
lower-cased name, so `TICKDATA_SOURCE_MY_FEED__KIND=demo` creates `my_feed`.
An environment-defined source with no `KIND` is an error.

`TICKDATA_SOURCES` and `TICKDATA_DEFAULT_SOURCE` accept an exact configured
name or its upper-cased environment spelling; a name that resolves to nothing
is an error. If two source names encode to the same environment segment, an
environment variable that picks that segment is an error until one is renamed.
Environment option values are strings and are converted by the source kind.
