# libtickdata

Tick data behind one interface, configured by the user rather than baked into
the library. A source definition picks a *kind* and passes the rest of its
table to that kind, so how a feed is parsed can change without changing the
`Tick` every consumer sees.

The repository ships the same core through these paths:

| Path | Deliverable |
|---|---|
| `crates/tickdata` | Rust library: `Tick`, `TickColumns`, `Config`, `TickSource`, OHLCV bars |
| `crates/tickdata-cli` | `tickdata` command |
| `crates/tickdata-py` | Python extension module, built as a wheel with maturin |
| `crates/tickdata-module` | Emacs dynamic module, wrapped by `tickdata.el` |
| `tickdata.el` | Emacs library, package `tickdata` (no modes, no keybindings) |

## Configuration

Defaults to `$XDG_CONFIG_HOME/tickdata/config.toml`, then
`~/.config/tickdata/config.toml`. `TICKDATA_CONFIG` or `--config` names
another file.

```toml
[sources.demo]
kind = "demo"
symbol = "ES"
count = 3
interval_ms = 1000
```

`kind` selects the Rust implementation; every other key is passed to it
untouched. Two kinds exist:

| Kind | Produces |
|---|---|
| `demo` | a deterministic synthetic feed, for tests and for wiring a binding |
| `files` | ticks read from CSV or Parquet files on disk |

Two identical runs of `demo` produce the same ticks; `count` sets how many.

### Reading files

```toml
[sources.es]
kind = "files"
paths = ["/data/ES-2024-*.csv", "/data/ES-trades.parquet"]
symbol = "ES"
```

| Key | Meaning |
|---|---|
| `path` | one path or glob pattern |
| `paths` | array of paths or glob patterns |
| `symbol` | instrument for a file with no symbol column; a file that carries one must agree |
| `timestamp_unit` | unit of a bare integer timestamp: `s`, `ms`, `us`, `ns` (default `ns`) |

Columns are found by name, in either format: `price` and `timestamp` are
required, `symbol` is optional, and a few common spellings (`ticker`, `time`,
`ts`, `px`, `last`, …) are accepted. A `size` and a `side` column are read and
dropped: a tick is the instant and the price, and a bar's volume is zero. A
timestamp is RFC 3339 or a bare integer in `timestamp_unit`; a bare integer
defaults to nanoseconds, and a value too small for a modern nanosecond epoch
logs one warning so a millisecond file is not silently placed in 1970.

A price must be positive and a symbol non-empty without whitespace. A row that
breaks one of those rules is skipped and counted, never silently turned into a
tick.

```csv
symbol,price,size,side,timestamp
ES,4775.25,2,buy,2024-01-01T00:00:00Z
```

Every file's ticks are merged and sorted by timestamp, so overlapping or
out-of-order files still aggregate correctly. One series holds one instrument:
a second symbol across the file set is an error. A row that cannot be read is
skipped and logged, never fatal.

Environment variables override the file and can define sources the file does
not mention:

| Variable | Effect |
|---|---|
| `TICKDATA_CONFIG` | config file path |
| `TICKDATA_SOURCES` | comma-separated source names to keep; empty keeps all |
| `TICKDATA_DEFAULT_SOURCE` | source used when the caller names none |
| `TICKDATA_SOURCE_<NAME>__KIND` | set or create a source kind |
| `TICKDATA_SOURCE_<NAME>__<OPTION>` | set one option as a string |
| `TICKDATA_DIGEST_STORE` | directory holding the input-content digest stamps (default `$XDG_CACHE_HOME/tickdata/digest-stamps`) |
| `TICKDATA_DISABLE_CACHE` | any value turns the bar cache off |

`<NAME>` is the configured source name upper-cased with non-alphanumeric
characters replaced by `_`. A source created from the environment alone gets
the lower-cased name, so `TICKDATA_SOURCE_MY_FEED__KIND=demo` creates `my_feed`.

## Command line

```console
$ tickdata sources
demo	demo
$ tickdata ticks --source demo --limit 2
source,symbol,timestamp,price
demo,DEMO,2024-01-01T00:00:00Z,100
demo,DEMO,2024-01-01T00:00:01Z,100.25
$ tickdata config
```

On a terminal, tick, bar and extent output is an aligned table with a header;
when piped it is CSV. `--format table|csv|json` picks a format explicitly, and
`--json` is an alias for `--format json`, emitting one JSON object per line.
Diagnostics go to stderr and honour `RUST_LOG`; tick data goes to stdout.

Shell completions are dynamic: `tickdata completions bash|zsh|fish|powershell|elvish`
prints the registration script, and the shell calls back into `tickdata` for
subcommands, flags, timeframe presets, and configured source names.

```console
$ eval "$(tickdata completions bash)"
```

## Bars

A source's ticks aggregate into OHLCV bars at any timeframe written as a count
and a unit (`30s`, `1m`, `5m`, `15m`, `1h`, `4h`, `1d`, `1w`) or in the label
form (`M15`, `H1`, `D1`, `W1`).

```console
$ tickdata bars --source demo --timeframe 5m --json
{"source":"demo","symbol":"DEMO","open_time":"2024-01-01T00:00:00Z", ...}
```

Bars carry decimal prices, so a JSON or CSV row renders them as strings with
trailing zeros trimmed, which keeps a value exact across a cold and a cached
run. A bar's volume is zero: a tick carries no traded size. A source that
computes in `f64` crosses the tick scale once, at eight decimal places.

The `extent` command reads only the cached edges, without decoding the bars:

```console
$ tickdata extent --source demo --timeframe 5m --json
{"source":"demo","open_time":"2024-01-01T00:00:00Z","close_time":"2024-01-01T00:05:00Z"}
```

A miss names its cause (cache off, no store, no source key, or no entry) and,
for an empty cache, the `bars` command that populates it. An empty series is
not cached.

Buckets follow the timeframe's own anchor: the Unix epoch for seconds through
days, the Monday after it for weeks. Empty buckets are dropped, so a series has
no placeholder for a period that printed nothing. Aggregation is associative
over aligned buckets: a large timeframe built from smaller cached ones is
identical to aggregating the ticks directly, which is what lets one load
pre-warm `1m → 5m → 15m → 1h`.

`load_bars_as_of(&config, source, timeframe, at)` reads the series as it stood
at an instant: ticks strictly before `at` survive, the bucket straddling the cut
is rebuilt from them (so it is a forming bar, not a fabricated one), and a cut
at a bucket edge drops that bucket. The cut is a read-time view; it writes no
cut-specific cache entry.

### Cache

A bar series is cached in one Nix store path, addressed by the program id, the
source definition (name, kind and options) and the timeframe. A hit maps one
rkyv archive and validates it without decoding: the payload is columnar in
32k-bar chunks, so a chunk decodes on its own thread and a price costs eight
bytes on disk. A miss aggregates and writes the entry on the way past. Entries
are unrooted, so `nix store gc` reclaims them.

A file-backed source has a second entry, one per source and shared by every
timeframe: the parsed series as two `i64` columns, a timestamp and a price
mantissa, plus one scale for the whole series. 16 bytes per tick instead of a
`Tick` per row, and the read is a mapping: the columns *are* the file's bytes,
so a later timeframe aggregates from page cache instead of parsing and sorting
the vendor files again. The files still decide the content — the entry is keyed
by their digest — and a series that was never cached is parsed once, merged by
`(timestamp, file index)`, and written as that entry.

Inside one process the parsed series and its bar series are also memoized per
source and timeframe, so repeated reads do not map, decode or aggregate the same
data twice, and a run with the cache off still reuses what it parsed. The memos
are validated by content digest or file stamps, so an edited feed replaces its
entries; concurrent cold reads of one key coalesce around one loader.

The store is written through the Nix daemon, so a client that is not in
`trusted-users` sees one warning and runs uncached. `TICKDATA_DISABLE_CACHE=1`
turns the cache off, and `--no-cache` aggregates from ticks for one command.

## Python

```console
$ nix build .#tickdata-py
$ python -c 'import tickdata; print(tickdata.ticks("demo", 1))'
```

`tickdata.ticks(source=None, limit=None, config=None)` returns
`tickdata.Tick` objects with read-only `symbol`, `timestamp` (RFC 3339) and
`price` attributes. `tickdata.sources(config=None)` lists names.
`tickdata.bars(source=None, timeframe="1m", config=None)` returns
`tickdata.Bar` objects whose `open_time` and `close_time` are RFC 3339 strings
and whose `open`, `high`, `low`, `close` and `volume` are decimal strings.
`tickdata.extent(source=None, timeframe="1m", config=None)` returns the
cached `(open_time, close_time)` strings, or `None` on a miss.
The wheel is at `result/dist/*.whl`.

## Emacs

The Elisp library loads the compiled dynamic module on first use:

```elisp
(require 'tickdata)
(tickdata-sources)                 ; ("demo")
(tickdata-ticks "demo" 2)          ; ((:source "demo" :symbol "DEMO" ...) ...)
(tickdata-bars "demo" "5m")        ; ((:source "demo" :open-time ...) ...)
(tickdata-bars-extent "demo" "5m") ; (:source "demo" :open-time ... :close-time ...)
```

The installed package carries the module path from its flake build. While
hacking on the Rust side, build the module and point the loader at it:

```console
$ nix build .#tickdata-module
$ TICKDATA_MODULE_FILE=$(readlink -f result)/lib/libtickdata_module.so emacs -Q -L . -l tickdata
```

Bars arrive as property lists with `:source`, `:symbol`, `:open-time`,
`:close-time`, `:open`, `:high`, `:low`, `:close`, `:volume` and `:ticks`;
times are RFC 3339 strings and decimals are strings. `tickdata-bars-extent`
returns the cached `:source`, `:open-time` and `:close-time`, or nil on a miss.

`tickdata-config-file` and the `TICKDATA_*` variables select the configuration,
exactly as for the CLI.  The crate already publishes `packages.tickdata` from
the Nix flake, so the Elisp package is `packages.tickdata-emacs`.

## Development

```console
$ nix develop            # Rust, Python and the formatter
$ nix develop .#emacs    # Emacs, for Elisp work
$ nix flake check        # cargo tests, clippy, doctests, wheel import, ERT, lint
$ nix fmt                # nixfmt, rustfmt, taplo
$ nix build              # CLI, also `nix build .#tickdata-cli`
$ nix build .#tickdata-doc
$ nix build .#tickdata-emacs
```

Rust formatting comes from `common.flakeModules.treefmt` and the edition from
`Cargo.toml`; keep both out of a repo-local `rustfmt.toml`, and let nixpkgs pin
the compiler.

## License

AGPL-3.0-or-later. See `LICENSE`.
