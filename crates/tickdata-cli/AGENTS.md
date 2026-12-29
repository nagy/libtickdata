# crates/tickdata-cli/AGENTS.md

## Purpose

Own the `tickdata` command: one clap tree, subcommand dispatch, output formats, dynamic shell completions, diagnostics host setup, error reporting, and the end-to-end tests/golden fixtures.

## Ownership

This doc owns the binary contract, clap definitions, dispatch, output/error policy, diagnostics subscriber, and CLI test expectations. `src/main.rs` owns arguments, dispatch, rendering, table formatting, tracing setup, and main's unit tests; `src/complete.rs` owns completion candidates. `tests/AGENTS.md` owns the test harness contract; `testdata/AGENTS.md` owns golden fixtures. Library behavior and config/cache/bar semantics live in `crates/tickdata/`.

## Local Contracts

- One clap tree in `src/main.rs`: `sources`, `ticks`, `extent`, `bars`, `config`, and `completions`, with the global `--config PATH` option. `completions` emits the registration script before configuration loading and spawns the same binary with `COMPLETE` set; the top-of-main completion hook answers completion requests before tracing/config loading. `complete.rs` supplies static timeframe candidates and source-name candidates loaded from the default config (errors yield no candidates).
- Output contracts: `sources` prints `name<TAB>kind` lines or a pretty JSON array with `name`/`kind`; `ticks` streams rows with `source`, `symbol`, `timestamp`, `price` (tick prices are exact normalized decimals: JSON numbers, CSV/table strings, columns `source,symbol,timestamp,price`); `bars` streams rows with `source`, `symbol`, `open_time`, `close_time`, `open`, `high`, `low`, `close`, `volume`, `ticks` (bar decimals are strings with trailing zeros trimmed, `volume` zero); `extent` prints `source`, `open_time`, `close_time`; `config` prints effective config as TOML (with `# default_source = "name"` when selected) or JSON (`sources` plus `default_source` when selected).
- Default output format for `ticks`/`extent`/`bars` is `table` when stdout is a terminal and `csv` when piped; `--format table|csv|json` picks explicitly and `--json` aliases `--format json` (clap rejects combining `--format` with `--json`). Default timeframe is `1m` and parses through the library's `parse_timeframe`, never a local grammar.
- Table rendering buffers the first 256 rows to size the columns for the header, then streams later rows through a bounded scratch buffer; column widths only grow, so a wider cell after the first chunk shifts later columns. It never holds the full table in memory.
- Source selection: `--source NAME`, else `TICKDATA_DEFAULT_SOURCE`, else the lexically first configured source; a missing/unknown source fails naming it. `bars --no-cache` calls `load_bars_uncached`; normal `bars` calls `load_bars`.
- `extent` reads cached edges only through `bars_extent_result`. Keep the miss causes distinct in `extent_error`: `CacheDisabled`, `NoStore`, `UnknownSource`, `NoKey`, and `NoEntry` each get their own message. `CacheDisabled`, `NoKey`, and `NoEntry` name the `tickdata bars --source … --timeframe …` command that populates it; `NoStore` gives its own hint; `read_extent` pre-checks unknown sources through `Config::sources`, so the `ExtentError::UnknownSource` arm is defensive. Never collapse the causes into one hint.
- Diagnostics and error reports go to stderr through `tracing`; `sources`, `ticks`, `extent`, `bars`, and `config` data go to stdout. `main.rs` installs the subscriber after the completion hook: `EnvFilter` from `RUST_LOG`, defaulting to `tickdata=info`; ANSI only when stderr is a terminal. A failing command logs the error and its cause chain to stderr and exits non-zero.
- A closed stdout pipe (`tickdata ticks | head`) is treated as success; a real stdout write failure (e.g. `/dev/full`) is reported and exits non-zero. The binary denies unsafe code.
- Library row-level warnings (skipped rows, small timestamp units) surface through tracing on stderr; `bars` logs one `N input row(s) skipped` warning when the loaded series skipped rows. Cold and cached runs render identical decimals.

## Work Guidance

- Add a subcommand with its clap variant in `main.rs`, dispatch arm, format/table renderer, and tests; keep argument definitions in clap docs and reuse library parsers/loaders rather than copying them.
- Keep `extent` miss mapping exhaustive over `ExtentError`; a new cause gets a distinct message (and the populate command where it applies).
- When CLI flags/output change, update `README.org`, `skills/tickdata/`, and `tests/`/golden fixtures in the same change. Never hand-edit golden snapshots.
- Preserve stream separation: data on stdout, diagnostics on stderr, error cause chains on failure, broken-pipe success. Keep the `completions` registration script independent of config loading; completion candidate lookup must degrade to no candidates on config errors.
- Add CLI integration tests with temp configs and isolated cache env; do not rely on the ambient config or machine store.

## Verification

- `nix flake check` — workspace gate (cargo tests, clippy, doctests, ERT, lint).
- `nix develop -c cargo test -p tickdata-cli` — clap/dispatch unit tests, `tests/cli.rs`, and `tests/golden.rs`.
- `nix develop -c cargo test` — fast loop over default workspace members.
- `nix develop -c cargo test -p tickdata-cli --test golden` — byte-compared golden snapshots.
- `nix build` / `nix build .#tickdata-cli` — packaged `tickdata` binary, completions install, and installed skill.

## Child DOX Index

This parent owns the clap tree, output formats, diagnostics host, and CLI contracts. Direct children:

- `tests/AGENTS.md` — integration test harness: real-binary invocation, temp configs, cache/env isolation, and golden comparison tests.
- `testdata/AGENTS.md` — committed golden fixture files, produced-by table, regeneration steps, and flake source-filter retention.
