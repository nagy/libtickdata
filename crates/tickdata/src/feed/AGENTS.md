# crates/tickdata/src/feed/AGENTS.md

## Purpose

Own the file-backed `files` source kind: expanding configured paths/globs, reading CSV and Parquet tick files, validating and skipping rows, sorting/merging files into one columns series, and serving cached/session series through the shared tick entry.

## Ownership

This doc owns `feed/mod.rs`, `feed/csv_file.rs`, and `feed/parquet_file.rs`. The parent `crates/tickdata/AGENTS.md` owns config resolution, cache keys/archives, series loading protocol, session memos, timeframes, and aggregation. This doc owns the file options/columns/row validation/merge behavior and the `FileSource` implementation of `TickSource`.

## Local Contracts

- One `files` kind handles both formats because the format is a property of the file, not the feed: CSV and Parquet files from one vendor merge into one series and share one config kind. Options are `path`, `paths`, `symbol`, and `timestamp_unit`; unknown options are rejected through `option::reject_unknown`.
- `path`/`paths` expand once per read: glob patterns (`*`, `?`, `[`) sort their matches, a literal path must name a file, duplicates across patterns are dropped keeping first-seen order, and a glob matching nothing warns. Every expanded file passes a cheap header/footer probe before the cache key and read: a missing, unreadable, wrong-schema, or zero-row file is warned and dropped on every load, even on a warm cache hit. The effective usable file list is passed to both the cache digest and the read, never re-expanded inside the read. A set with no usable file returns the first file error rather than an empty series. A non-empty file that fails while parsing is warned and dropped too; when other files produced ticks the read succeeds. A symbol mismatch is always fatal and never dropped.
- Columns are matched by name, case-insensitively, with one shared alias list for both formats: timestamp `timestamp`, `time`, `ts`, `datetime`, `date`; price `price`, `px`, `last`; symbol `symbol`, `instrument`, `ticker`. Price and timestamp are required. A symbol column is optional only when the source sets `symbol`; if both exist they must agree. `size` and `side` columns are read and dropped, never a reason to skip a row.
- Value rules: a price must be strictly positive; a symbol must be non-empty without whitespace; a row that breaks a rule or cannot be read is skipped, counted, and warned, never fatal. A row naming another instrument fails the read with `SourceError::SymbolMismatch` rather than being skipped. One series holds one instrument.
- A timestamp is RFC 3339 or a bare integer in `timestamp_unit` (`s`, `ms`, `us`, `ns`; default `ns`). Existing dumps use nanoseconds; a bare integer below `100_000_000_000_000_000` logs one warning per process that `timestamp_unit` may be needed, suppressed when the unit is explicit or non-nanosecond.
- A file source never builds a `Vec<Tick>`. Files parse in parallel into per-file columns (or row buffers on the general fallback path), each file is sorted on its own in parallel and converted into columns, and the merge folds those columns by `(timestamp, file index)` into the series' columns — equal instants preserve file order, matching one stable sort over the concatenation. Disjoint sorted ranges concatenate directly, overlapping files merge by cursor scan or heap, and a single file reuses its columns without copying. Peak memory includes each file's row buffer and columns plus the merged columns, never a `Vec<Tick>`.
- CSV headers drive column lookup; large quote-free CSV files split on line boundaries into parallel chunks, while quoted, small, or oversized files stream through `csv::Reader`. Parquet row groups decode in parallel from handles of one file snapshot, project only the columns the reader uses, and combine in file order with ordered warnings and deterministic symbol errors; Parquet supports `float64`, `int64`, and `decimal128` prices, Arrow timestamps of any unit, or `int64` timestamps in `timestamp_unit`; nulls in required columns and invalid values are skipped/counted with file-relative row or line numbers in warnings. Float values cross into decimal only at `TICK_SCALE_DP`.
- Parquet's fast column path decodes required `Decimal128`/`Int64` price and nanosecond timestamp columns directly into `(i64, i64)` columns when the symbol is absent from the file, configured, or inferred from footer statistics proving every row carries one constant trimmed symbol. A symbol column must have footer statistics proving one symbol across all rows and row groups, matching the configured `symbol` when set. Nullable fields, other types, invalid rows, and non-constant or unprovable symbols fall back to the general row path so skip counts, warnings, and errors stay identical.
- For a file set whose files are all Parquet, have one symbol proven constant by footer statistics (configured, or inferred when the option is absent with every file agreeing), and use the fast column schema, direct bar loads (`load_bars`, `load_bars_uncached`, and no-digest loads) aggregate row groups straight into bars in parallel and merge the bars, bypassing the tick series and its memo when the rows are clean and the row groups/files are already sorted and disjoint. Any skipped row, unsorted range, overlap, unsupported schema, non-nanosecond timestamp, or unprovable or disagreeing symbol falls back to the general tick-series path, so output, skipped counts, warnings, and errors remain identical. The direct bar path writes no tick entry into the process memo or store; a cached direct miss writes only the requested bar entry.
- The read path delegates the store-hit → session-memo → leader-gate → parse/publish protocol to the parent-owned `series_load::load`, and supplies the expanded file list, the freshness check (`snapshot_matches`), and `read_sources`; if the files change while parsing, the parse result is not stored under the stale digest/stamps and the load retries. A mapped store hit is served as a mapping; a fresh parse writes the tick entry only when the caller asks for tick caching, and serves it from the mapping in that case. Bar loads pass tick caching off, so they never write a tick entry; `load_ticks` passes it on. `skipped` counts survive cache hits.
- `FileSource::columns` returns the parsed/mapped `TickSlice` so aggregation uses the columns fast path. The `Iterator` implementation yields ticks by converting rows from that slice and skips corrupt entries without ending the stream.

## Work Guidance

- Keep the shared alias arrays (`TIMESTAMP_COLUMNS`, `PRICE_COLUMNS`, `SYMBOL_COLUMNS`) and the CSV/Parquet lookup code aligned; a new alias belongs in one list for both formats.
- Keep the parse seam returning rows/columns, never `Vec<Tick>`; preserve the per-file sort plus `(timestamp, file index)` merge order, and keep the disjoint/cursor/heap merge paths producing the same order.
- When adding a file-affecting option, add it to `KNOWN_OPTIONS`, the `FileOptions` parser, the session key if it changes what the parse produces, and the cache digest input if it names external data. Add tests for both formats and the option.
- Preserve skipped-row counts, file-relative warning locations, and the one-instrument rule; validate snapshots/digest after parsing so stale bytes are never stored. Keep the Parquet fast paths strictly fallback-based when their schema, symbol-statistics, cleanliness, or sortedness proofs do not hold. Keep the cheap header/footer probe separate from row parsing so empty/broken files warn on every load before a cache hit.
- Update `README.org` and the agent skill when file options or column aliases change.

## Verification

- `nix flake check` — workspace gate.
- `nix develop -c cargo test -p tickdata` — feed unit tests, config/cache tests, and library doctests.
- `nix develop -c cargo test -p tickdata-cli --test golden` — end-to-end file-kind snapshot coverage.
- `nix build .#tickdata-doc` — documentation build.

## Child DOX Index

No child docs. The parent `crates/tickdata/AGENTS.md` owns cache keys/archives, session memos, timeframes, and aggregation.
