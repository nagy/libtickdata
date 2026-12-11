# AGENTS.md — libtickdata

## Purpose

Tick data behind one interface: a configured source kind produces `Tick`s, and
the crate aggregates them into cached OHLCV bars. Rust 1.87, edition 2024.
License: AGPL-3.0-or-later. Ships the `tickdata` crate and command, a Python
extension module, and an Emacs module wrapped by `tickdata.el`.

## Layout

- `crates/tickdata` — the library: tick and bar types, timeframes, config, the
  `demo` and `files` kinds, aggregation, the Nix-store cache.
- `crates/tickdata-cli` — the `tickdata` command; `testdata/` holds the golden
  snapshots.
- `crates/tickdata-py` — pyo3 extension module, built as a wheel by maturin.
- `crates/tickdata-module` — Emacs dynamic module.
- `tickdata.el`, `test/` — the Elisp library and its ERT suite.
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
  input to `cache::source_digest`. Enforced for the `files` kind by
  `a_file_source_key_follows_the_bytes`; a new kind needs its own.
- Prices and sizes are `Decimal` from parse to bar. `f64` crosses only in
  `Price::from_f64`/`Quantity::from_f64`, at `TICK_SCALE_DP`, for sources that
  compute in floats.
- Never hold a lock across rayon work. A worker parked on a lock is a worker the
  hash or the aggregation cannot use. Enforced by
  `digest::tests::concurrent_reads_agree`.
- Bump `CACHE_EPOCH` and the `MAGIC` version byte together when the bar archive
  layout moves. rkyv's byte check accepts both layouts.
- Regenerate the golden snapshots instead of hand-editing them; see
  `crates/tickdata-cli/testdata/README.md`.
- The elisp library stays a library: no modes, no keybindings.
