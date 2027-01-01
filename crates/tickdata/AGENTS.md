# crates/tickdata/AGENTS.md

## Purpose

Own the `tickdata` library: the shared `Tick`/`OhlcvBar` surface, `TickColumns`, `Timeframe` arithmetic, config/environment resolution, source kinds (`demo` and `files`), tick-to-bar aggregation, the Nix-store tick/bar cache and archive formats, process memos, and the load/extent/as-of read APIs.

## Ownership

This doc owns the crate-level contracts and the top-level modules under `src/`. The file-backed source parser (`feed/mod.rs` and CSV/Parquet readers) is owned by `src/feed/AGENTS.md`; root `tickdata.el` and `test/` own the Elisp binding/ERT; `crates/AGENTS.md` owns cross-crate and shared value/tooling rules.

Top-level modules owned here include: `lib.rs` (public facade and re-exports), `bar.rs` (OHLCV type and aggregation kernel), `bars.rs` (load/extent/as-of paths), `cache.rs` (Nix-store cache, keys, digest stamps), `bar_archive.rs` / `tick_archive.rs` (on-disk archive formats), `config.rs` (config/env resolution), `demo.rs` (synthetic kind), `feed/` (child), `series_load.rs` (shared tick-series load protocol), `session.rs` / `shared_load.rs` (process memos and leader coalescing), `source.rs` (`TickSource`/`SourceError`), `tick.rs` / `tick_column.rs` (values and columns), `timeframe.rs` (bucket arithmetic/labels), `date.rs`, `option.rs`, `program_id.rs`, and `build.rs`.

## Local Contracts

**Public surface and values**

- Public domain types are the crate's own: `Tick`, `OhlcvBar`, `Timeframe`, `Price`, `Quantity`, `Symbol`, `TickColumns`, `TickSlice`. `Decimal` and `Timestamp` are deliberate scalar/instant re-exports, and `toml::Table`/`toml::de::Error` appear at the untyped config seam. A dependency type in a new domain `pub` signature is a regression, not a shortcut.
- Bar values rescale to at least `BAR_SCALE_DP` (5 places), which only adds digits and never rounds. The shared `f64` crossing and value rules live in `crates/AGENTS.md`; Parquet floats round to `Decimal` at `TICK_SCALE_DP` before `Price::new`.
- `Symbol` shares one allocation behind an `Arc<str>`, so cloning a tick or symbol is cheap; keep per-tick paths from allocating a symbol copy.
- Local column details: instants are `i64` nanoseconds; a series naming no instrument cannot be aggregated (`ColumnError::NoSymbol`); the shared `TickColumns`/`TickSlice` widening and one-instrument rules live in `crates/AGENTS.md`.

**Sources and config**

- A `SourceConfig` names a `kind` and carries the rest of its table as untyped options passed to that kind. Kinds reject unknown options through `option::reject_unknown` and read typed values through the shared `option` helpers so two kinds cannot disagree about a value's meaning. Current kinds are `demo` and `files`, listed in `SOURCE_KINDS`.
- `Config::load_from` resolves the config in order: explicit `--config`/argument, `TICKDATA_CONFIG`, `$XDG_CONFIG_HOME/tickdata/config.toml`, `$HOME/.config/tickdata/config.toml`. A missing default file is an empty config; an explicitly named missing file is an error. Environment variables (`TICKDATA_SOURCES`, `TICKDATA_DEFAULT_SOURCE`, `TICKDATA_SOURCE_<NAME>__KIND`/`<OPTION>`) override the file afterwards; source selection is the named source, then the env default, then the lexically first configured source.
- The `demo` source is deterministic and needs no seed; it rejects unknown options and validates that the price stays positive across `count` ticks. The `files` source owns CSV/Parquet parsing in `feed/AGENTS.md`; both formats merge into one sorted series.
- A file-backed kind expands its globs once and filters the usable files with a cheap header/footer probe before the cache key and read. A missing, unreadable, wrong-schema, or zero-row file is warned and dropped on every load, including a warm cache hit; the effective usable path list feeds both the cache digest and the read, so an entry never names bytes the run did not read. Non-empty parse failures are dropped with a warning too, while a symbol mismatch is always fatal; a set with no usable file errors with the first file error. Do not re-expand or re-probe a file source's list inside the read path.

**Aggregation and timeframes**

- Aggregation is associative over aligned buckets: open is the first tick's price, close the last, high and low the extremes, volume and tick count the sums. Buckets follow the timeframe's own anchor — epoch-aligned for seconds through days, Monday for weeks — through `Timeframe::bucket_start`; empty buckets are dropped rather than emitted flat. A tick stream must be ascending, a late tick is dropped, and a second symbol is an error.
- `aggregate_columns` is the one aggregation kernel. `aggregate`/`aggregate_slice` feed it; `aggregate_bars` chains already-built smaller bars; `load_bars` goes through it. A source that already holds its ticks answers `TickSource::columns`; aggregate that slice instead of cloning every tick through the iterator.
- A chained rung must share its target's bucket anchor: minute rungs are epoch-aligned and weeks open on Monday, so `Weeks(n)` with `n > 1` chains through `Weeks(1)` rather than `Minutes(10080)`, while `Weeks(1)` uses the day rung (`Minutes(1440)`) whose boundaries tile the week. `chain_sub_timeframe` picks the largest standard rung strictly below the target that tiles it exactly; a rung mismatch would make chained bars differ from direct aggregation.
- Timeframes parse as a count and unit (`30s`, `1m`, `4h`, `1d`, `1w`) or label form (`M15`, `H1`, `D1`, `W1`); zero counts and unknown units are rejected. The duration plus its bucket anchor belong in cache keys, so `Weeks(1)` and `Days(7)` are different entries.

**Cache and archives**

- The store, daemon, fingerprints, and file-digest memo come from `common_nix_store`; `cache.rs` owns tickdata's key fields and archive names. Every entry is one Nix store path; entries are unrooted, so `nix store gc` reclaims them. There is no prune command or cache subcommand.
- A cache read failure is a miss, never an error: rebuild and write on the way past. A write refusal warns once with the `TICKDATA_DISABLE_CACHE` hint (usually a client missing from `trusted-users`). An empty series is not cached. `TICKDATA_DISABLE_CACHE` disables cache paths; `--no-cache` is the CLI's one-command opt-out; the process memos still reuse already-parsed series when the cache is off.
- A tick entry is keyed by the source digest and carries no timeframe: it is the whole merged series, so every timeframe maps it. It is written by `load_ticks` (and streaming tick loads), never by a bar load. A bar entry carries its timeframe *and* its bucket anchor. Both live in the same store and neither is rooted.
- A source digest covers the source name, kind, and option table plus, for a file-backed kind, the content digest of its files. A kind whose output depends on an input outside its option table must add that input to `cache::source_digest_with`; this is enforced for the `files` kind by `a_file_source_key_follows_the_bytes`, and a new kind needs its own test. A file-backed source whose files cannot be hashed has no key and runs uncached.
- The file-digest domain in `common_nix_store` moves with `hash_files` or `Fingerprint`; without the bump a new hash pass would reuse an old stored digest.
- `program_id` carries the source identity (`TICKDATA_GIT_REV`), build profile, architecture, and `CACHE_EPOCH`. `build.rs` derives the source identity from the crate version and a digest over the library sources/manifest/build script/workspace lockfile unless `TICKDATA_GIT_REV` overrides it; library edits move cache keys, and the flake leaves the identity to `build.rs` so no source-tree metadata enters derivations.
- The bar archive is an rkyv archive (`MAGIC` `TDTBAR\x03`) of columnar chunks with series-level symbol and scales, no per-bar `ts_close` column (validated against the timeframe at encode and derived from it at decode), a parallel encoder, and an extent reader that touches only the chunks' opening timestamps. The tick archive is deliberately not rkyv: a flat little-endian mapped header plus two `i64` columns (`MAGIC` `TDTICKS\x01`), read by hand so the bytes are the columns. Bump `CACHE_EPOCH` and the relevant `MAGIC` version byte together when either layout moves; rkyv's byte check accepts both layouts and the tick header is hand-read, so the pinned tests (`bar_archive::tests::the_archive_layout_is_pinned`, `tick_archive::tests::the_layout_is_pinned`) are the guard. A damaged, misaligned, or unknown-version blob is a miss, never an error or panic.
- Never store bytes under a digest the files stopped matching: validate after parsing or aggregating and restart the load on a change. `bars.rs` checks the prepared inputs/digest after parse and after aggregation and loops; a stale write must not outlive the snapshot it came from.
- Never hold a lock across rayon work. A worker parked on a lock is a worker the hash or aggregation cannot use; enforced by `cache::tests::concurrent_digests_agree`. The session memo, load loops, and `shared_load` gates yield to rayon (or sleep outside the pool) and recheck the memo while one leader parses/aggregates; the leader gate releases on `Drop`, so a failed load does not wedge later callers.

**Loads and process memos**

- Every tick-series load, file-backed or streaming, goes through `series_load::load`: it owns the series identity key, the leader gate, the store read/write, the process memo read/write, and the stale-snapshot retry; source kinds supply only their read and freshness check. Do not add a second copy of that loop in a source kind or `bars.rs`.
- `load_bars` is cache first, then a cached standard lower rung that tiles the timeframe, then eligible Parquet row-group-to-bars direct aggregation, then ticks; a cache hit returns exactly what aggregation would produce, including the skipped-row count. A cold load writes only the requested bar entry (no chain pre-warm and no tick entry); a bar load never writes a tick series. `load_ticks` maps a stored tick series or parses/merges/sorts/writes one. `load_bars_uncached` aggregates from ticks without reading or writing the cache, while still using the process bar memo; for eligible Parquet file sets (see `src/feed/AGENTS.md`) it takes the direct row-group-to-bars fast path and writes no tick series to the process tick memo. `load_bars` with no digest/store also takes that direct bar path. `load_bars_as_of` rebuilds a straddling bucket without writing tick or cut-specific entries.
- `load_bars_as_of` is a read-time prefix: keep completed bars, rebuild only the bucket the cut lands inside from surviving ticks, and write no cut-specific cache entry. A cut at a bucket edge drops that bucket. It is not exposed by the CLI or Emacs binding.
- `bars_extent_result` names why an extent missed (`CacheDisabled`, `NoStore`, `UnknownSource`, `NoKey`, `NoEntry`); the CLI must not collapse them into one hint. `bars_extent` is the `Option` convenience over the same path.
- The parsed series is memoized per source in the process memo (`session.rs`), keyed by content digest when one exists and otherwise by the source definition plus its options/files, and validated against file fingerprints for file-backed sources; bar series are memoized per source and timeframe beside it with the same key/stamp rule. Same stamps keep the first result, changed stamps replace it, and a series a caller still holds is not evicted to make room; `MAX_SESSIONS`/`MAX_BAR_SERIES` evict only unpinned entries and can be exceeded when all entries are pinned. The direct Parquet bar fast path populates the bar memo without a tick memo entry and is used by cached bar loads as well as uncached ones.

## Work Guidance

- Add a source kind by registering it in `SOURCE_KINDS` and `Config::build_source`, parsing options through `option` helpers with `reject_unknown`, and adding any external input to `cache::source_digest_with` plus a digest test. Update README/skill/binding docs for new config keys.
- Keep `aggregate_columns` as the one aggregation kernel; build larger bars through `chain_sub_timeframe` with the matching bucket anchor; use `TickSource::columns` when a source already holds its series.
- For cache or archive changes: bump `CACHE_EPOCH` and the affected `MAGIC` version byte together, update the pinned layout test, validate snapshots after parse/aggregate and loop on change, and keep locks off rayon workers.
- Keep new public domain types the crate's own and re-export through `lib.rs`; existing `Decimal`/`Timestamp`/config-`toml` dependency surfaces stay deliberate. Add doctests for new public usage and keep module docstrings current.
- Keep file parsing in `feed/` under its child contract; update `feed/AGENTS.md` when options, columns, or merge rules change.
- Update `README.org`, `skills/tickdata/`, and Emacs docs when config, cache, or public behavior changes.

## Verification

- `nix flake check` — workspace gate (cargo tests, clippy, doctests, ERT, lint).
- `nix develop -c cargo test -p tickdata` — crate unit/integration/doctest tests.
- `nix develop -c cargo test` — fast loop over all default members.
- `nix build .#tickdata-doc` — library documentation build.
- Focused contracts: `cache::tests::concurrent_digests_agree`, `cache::tests::a_file_source_key_follows_the_bytes`, `bar_archive::tests::the_archive_layout_is_pinned`, `tick_archive::tests::the_layout_is_pinned`.

## Child DOX Index

This parent owns public types, config/sources, aggregation/timeframes, cache/archives, memos, and load APIs. Direct child:

- `src/feed/AGENTS.md` — the `files` kind: path/glob expansion, CSV and Parquet parsing, row validation/skip rules, timestamp units, parallel parse and sorted merge into columns.
