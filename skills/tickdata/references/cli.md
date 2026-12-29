# tickdata CLI

Assumes `tickdata` is on `PATH`. The global `--config PATH` option may appear
before or after a subcommand.

## Commands

```console
tickdata sources [--json]
tickdata ticks [--source NAME] [--limit N] [--format json|table|csv] [--json]
tickdata extent [--source NAME] [--timeframe TF] [--format json|table|csv] [--json]
tickdata bars [--source NAME] [--timeframe TF] [--format json|table|csv] [--json] [--no-cache]
tickdata config [--json]
tickdata completions <bash|zsh|fish|powershell|elvish>
```

- `sources` lists source names and kinds. Default output is
  `name<TAB>kind` per line; `--json` emits a pretty JSON array of
  `{"name": ..., "kind": ...}` objects.
- `ticks` streams ticks from the selected source, or stops after `--limit N`.
  JSON is one object per line: `source`, `symbol`, `timestamp`, and `price`
  (an exact JSON number). Table and CSV use the columns `source`, `symbol`,
  `timestamp`, and `price` with exact decimal prices.
- `bars` aggregates one series. `--timeframe` defaults to `1m`. JSON is one
  object per line: `source`, `symbol`, `open_time`, `close_time`, `open`,
  `high`, `low`, `close`, `volume`, and `ticks`. The price and volume fields
  are decimal strings with trailing zeros trimmed, so cold and cached runs
  render identically. Table and CSV use the same headers:
  `source,symbol,open_time,close_time,open,high,low,close,volume,ticks`.
- `extent` reads only cached edges, without decoding the bars. Its JSON object
  has `source`, `open_time`, and `close_time`; table and CSV use the same
  columns with underscores. A miss exits non-zero with a cause-specific
  message; `CacheDisabled`, `NoKey`, and `NoEntry` name the `tickdata bars ...`
  command that populates it, while `NoStore` and `UnknownSource` give their own
  hints.
- `config` prints the effective configuration, after environment overrides.
  TOML is the default; `--json` prints `sources` and, when selected, a
  `default_source` field. In TOML the selected default appears as a leading
  `# default_source = "name"` comment because the file format has no field for
  it.
- `completions` prints the dynamic-completion registration script for the named
  shell. The script calls back into `tickdata` to complete subcommands, flags,
  timeframe presets, and configured source names.

Default output format for `ticks`, `bars`, and `extent` is table on a terminal
and CSV when piped. `--format` picks a format explicitly, and `--json` is an
alias for `--format json`. Table output buffers only its first 256 rows to
size columns, then streams; a wider value after that can shift later columns.
Use CSV or JSON for machine parsing.

## Shell completions

```bash
eval "$(tickdata completions bash)"
```

```zsh
eval "$(tickdata completions zsh)"
```

```fish
tickdata completions fish | source
```

`powershell` and `elvish` are accepted too. Source-name completion reads the
standard config lookup (`TICKDATA_CONFIG` or the XDG default).

## Source selection

`--source NAME` selects a configured source. When omitted, the CLI uses
`TICKDATA_DEFAULT_SOURCE`; if that is unset, it uses the first configured
source name. The configuration map is sorted, so this is the lexically first
source.

## Timeframes

`--timeframe` defaults to `1m`. Accepted forms and bucket rules are in
[bars and timeframes](bars.md).

## Logging and errors

- Tick and bar rows go to stdout. Diagnostics go to stderr through `tracing`.
- `RUST_LOG` filters diagnostics with `tracing_subscriber::EnvFilter`; the
  default filter is `tickdata=info`. `RUST_LOG=off` silences output.
- Row-level parse problems are warnings and do not fail the command. `bars`
  warns once with the total `N input row(s) skipped` when any rows were
  skipped, so check stderr when counts or completeness matter.
- A failing command exits non-zero and logs the error plus its cause chain.
- A closed stdout pipe (`tickdata ticks | head`) is treated as success.
- Invalid config, unknown source, unknown kind, invalid timeframe, missing
  files, and unreadable required columns are fatal errors.

## Examples

```bash
tickdata sources
tickdata ticks --source es --limit 5 --format table
tickdata bars --source es --timeframe 15m --format csv
tickdata bars --source es --timeframe 1h --no-cache
tickdata extent --source es --timeframe 1h
tickdata config --json
```
