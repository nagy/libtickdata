# AGENTS.md — libtickdata

## Purpose

Tick data behind one interface: a configured source kind produces `Tick`s, and
the crate aggregates them into cached OHLCV bars. Rust 1.95, edition 2024.
License: AGPL-3.0-or-later. Ships the `tickdata` crate and command, a Python
extension module, and an Emacs module wrapped by `tickdata.el`.

## Layout

- `crates/tickdata` — the library: tick and bar types, tick columns, timeframes,
  config, the `demo` and `files` kinds, aggregation, the Nix-store cache (a
  mapped tick entry per source, a mapped bar entry per timeframe) and the
  process' parsed-series memo. The store, daemon, fingerprints and file-digest
  memo come from `common_nix_store`; `cache.rs` owns tickdata's key fields and
  archive names.
- `crates/tickdata-cli` — the `tickdata` command; `testdata/` holds the golden
  snapshots.
- `crates/tickdata-py` — pyo3 extension module, built as a wheel by maturin.
- `crates/tickdata-module` — Emacs dynamic module.
- `tickdata.el`, `test/` — the Elisp library and its ERT suite.
- `skills/tickdata/` — the agent skill, installed by `installAgentSkills`
  under `share/skills/<package>/tickdata/`.
- `flake.nix` — package, checks, dev shells, treefmt, via `nagy/common`.

## Build and test

- `nix flake check` — the gate.
- `cargo test` — fast loop inside `nix develop`.
- `nix fmt` — rustfmt, taplo, nixfmt.

## Rules

- Public API types are the crate's own: `Tick`, `OhlcvBar`, `Timeframe`,
  `Price`, `Quantity`. A dependency's type in a `pub` signature is a regression,
  not a shortcut.
- A kind whose output depends on an input outside its option table must add that
  input to `cache::source_digest_with`. Enforced for the `files` kind by
  `a_file_source_key_follows_the_bytes`; a new kind needs its own.
- Prices are `Decimal` from parse to bar. `f64` crosses only in
  `Price::from_f64`/`Quantity::from_f64`, at `TICK_SCALE_DP`, for sources that
  compute in floats.
- A tick carries the instant and the price. It has no size and no side, and a
  bar's volume is zero: a `size` or `side` column in a vendor file is read and
  dropped, never a reason to skip a row.
- A tick series is two `i64` columns and one scale (`TickColumns`). A reader
  takes a `TickSlice`; a `Vec<Tick>` exists only at the parse seam and in the
  bindings. Widening a mantissa is exact or refused, never rounded, and one
  series holds one instrument.
- `Price` is strictly positive, `Quantity` non-negative, and `Symbol` non-empty
  without whitespace. Their constructors return `Result`, and serde revalidates;
  a feed row that breaks a rule is skipped, never wrapped.
- A file kind's bare integer timestamp is nanoseconds unless `timestamp_unit`
  says otherwise. Existing dumps came that way; a small value logs one warning.
- `bars_extent_result` names why an extent missed (`CacheDisabled`, `NoStore`,
  `NoKey`, `NoEntry`); the CLI must not collapse them into one hint.
- A file-backed kind expands its globs once. The cache digest and the read take
  the same path list, so an entry can never name bytes the run did not read.
- The file-digest domain in `common_nix_store` moves with `hash_files` or
  `Fingerprint`; without the bump a new hash pass would reuse an old stored
  digest.
- A source that already holds its ticks answers `TickSource::columns`; aggregate
  that slice instead of cloning every tick through the iterator. `load_bars`
  goes through `aggregate_columns`, the one kernel.
- A file source never builds a `Vec<Tick>`: files parse in parallel into
  columns, each is sorted on its own, and the merge folds them by
  `(timestamp, file index)` straight into the series' columns.
- `load_bars_as_of` is a read-time prefix: keep completed bars, rebuild only the
  bucket the cut lands inside from surviving ticks, and write no cut-specific
  cache entry.  A cut at a bucket edge drops that bucket.
- A chained rung must share its target's bucket anchor: minute rungs are
  epoch-aligned, weeks open on Monday, so `Weeks(n)` chains through `Weeks(1)`
  rather than `Minutes(10080)`.
- Never hold a lock across rayon work. A worker parked on a lock is a worker the
  hash or the aggregation cannot use. Enforced by
  `cache::tests::concurrent_digests_agree`.
- Bump `CACHE_EPOCH` and the `MAGIC` version byte together when either archive
  layout moves: the bar archive and the flat tick archive. rkyv's byte check
  accepts both layouts, and the tick archive's header is read by hand.
- A tick entry is keyed by the source digest and carries no timeframe; the
  entry is the whole merged series, so every timeframe maps it. A bar entry
  carries its timeframe *and* its bucket anchor: `Weeks(1)` and `Days(7)` are
  different entries. Both live in the same store and neither is rooted.
- Never store bytes under a digest the files stopped matching: validate after
  parsing or aggregating and restart the load on a change.
- The parsed series is memoized per file set for the life of the process
  (`session.rs`), validated against the files' fingerprints. Bar series are
  memoized per source and timeframe beside it, keyed by the content digest when
  one exists and validated by stamps otherwise. Never hold either lock across
  rayon work: a worker parked on a lock is a worker the read cannot use. One
  caller parses or aggregates while others yield to rayon and recheck the memo,
  so concurrent reads do not repeat the same work.
- Regenerate the golden snapshots instead of hand-editing them; see
  `crates/tickdata-cli/testdata/README.md`.
- The elisp library stays a library: no modes, no keybindings.
