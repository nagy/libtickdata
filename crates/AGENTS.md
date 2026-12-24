# crates/AGENTS.md

## Purpose

Own the three workspace crates and the rules they share: cross-crate boundaries, Cargo/lint/toolchain conventions, shared Rust/domain contracts, and diagnostics/test expectations.

## Ownership

This doc owns crate boundaries, shared Rust and domain conventions, and workspace build/test expectations. Each crate's own AGENTS.md owns its modules, workflows, and local verification. The repository root owns the workspace `Cargo.toml` metadata, dependency pins, shared lint table, and `flake.nix`.

The workspace members are:

- `crates/tickdata` — the library: tick/bar types, tick columns, timeframes, config, source kinds (`demo`, `files`), aggregation, Nix-store cache, archive formats, process memos, and read APIs.
- `crates/tickdata-cli` — the `tickdata` binary plus CLI integration tests and golden `testdata/`.
- `crates/tickdata-module` — the Emacs dynamic module `libtickdata_module.so` (`crate-type = ["cdylib", "rlib"]`).

`tickdata.el` at the repo root and its `test/` ERT suite are owned by the root and `test/AGENTS.md`; the `skills/` tree is owned by `skills/tickdata/AGENTS.md`.

## Local Contracts

- Dependency direction: `tickdata-cli` and `tickdata-module` depend on the `tickdata` library; `tickdata` depends on neither. CLI, module, and Elisp wrap the library's public API and shared config/cache behavior; do not duplicate config parsing, bar aggregation, or cache logic in a consumer.
- Workspace metadata in the root `Cargo.toml`: `version = "0.1.0"`, `edition = "2024"`, `rust-version = "1.95"`, `license = "AGPL-3.0-or-later"`, `publish = false`. Shared dependency pins live in `[workspace.dependencies]`; members opt in with `dep.workspace = true`.
- Workspace lints: `missing_copy_implementations`, clippy `pedantic` and `nursery`, `missing_const_for_fn`, and `wildcard_enum_match_arm` are warnings. Each crate opts in with `[lints] workspace = true`. Warnings are not relaxed per file without a local reason.
- Formatting comes from `common.flakeModules.treefmt`; do not add a repo-local `rustfmt.toml`. `nix fmt` is the formatter, and nixpkgs pins the compiler.
- Crate roots deny unsafe code (`#![deny(unsafe_code)]`). Any unavoidable unsafe is a narrow local `#[allow(unsafe_code, reason = …)]` with the bounds/alignment invariant stated at the site, as in the mapped tick archive slice.
- Errors use `derive_more::{Display, Error, From}` (or existing typed enums); do not add `thiserror`. Public entry points answer typed errors, and CLI error reporting keeps the cause chain.
- Shared domain shape: a `Tick` carries symbol, instant, and price — no size and no side; a bar's volume is zero. A vendor `size` or `side` column is read and dropped, never a reason to skip a row.
- Shared value rules: prices are `Decimal` from parse to bar; `f64` crosses at `TICK_SCALE_DP` only, through `Price::from_f64` / `Quantity::from_f64` or the Parquet float reader's rounded `Decimal`, for sources that compute in floats. `Price` is strictly positive, `Quantity` non-negative, and `Symbol` non-empty without whitespace; constructors return `Result` and serde revalidates. A feed row that breaks a value rule is skipped, never wrapped.
- Shared tick-series shape: a series is two `i64` columns and one scale (`TickColumns`), and a reader takes a `TickSlice`; a `Vec<Tick>` exists only at the parse seam and in the bindings. Widening a mantissa is exact or refused, never rounded, and one series holds one instrument.
- Diagnostics: libraries emit `tracing` events; the CLI host installs its subscriber on stderr and writes data to stdout. The Emacs module signals errors to Lisp rather than installing a subscriber. Keep data and diagnostics on separate streams.
- Tests: library unit tests get a per-process scratch store in `cache.rs` when `NIX_STORE_DIR` is unset. CLI cache tests that exercise cache point `NIX_STORE_DIR` at a temp store (e.g. `tests/cli.rs`); golden tests clear `TICKDATA_DISABLE_CACHE`/`TICKDATA_DIGEST_STORE`/`RUST_LOG` but leave the store and other config environment ambient, so they are not isolated under local `cargo test`. New cache-sensitive tests must set scratch `NIX_STORE_DIR`/`TICKDATA_DIGEST_STORE` and clear ambient `TICKDATA_*` config variables; ERT tests that exercise cache isolate themselves with a scratch store or `TICKDATA_DISABLE_CACHE`.

## Work Guidance

- Keep the one-way dependency edge: consumers call the `tickdata` library; do not add CLI/emacs dependencies to the library or reimplement its config/bar/cache pipelines in a consumer.
- Put shared dependency pins in the root workspace manifest, use the workspace lint table, and keep formatting config in `nagy/common`.
- Preserve the shared tick/value/column contracts across crates and bindings; a new public shape goes through the library's own types.
- Add tests with the existing isolation patterns: temp configs for CLI tests, scratch `NIX_STORE_DIR` for cache tests, and ERT temp configs/restored environment variables for Elisp.
- Run `nix fmt` before commit and `nix flake check` before handoff.

## Verification

- `nix flake check` — the gate: cargo tests, clippy, doctests, ERT, and lint.
- `nix develop -c cargo test` — fast loop over the default members `tickdata`, `tickdata-cli`, and `tickdata-module`.
- `nix develop -c cargo test -p tickdata` / `-p tickdata-cli` / `-p tickdata-module` — per-crate runs.
- `nix fmt` — rustfmt/taplo/nixfmt formatter.
- `nix build .#tickdata-doc` — library docs; `nix build .#tickdata-emacs` — Elisp package with ERT check.

## Child DOX Index

The parent owns cross-crate boundaries and shared conventions. Direct children:

- `tickdata/AGENTS.md` — library internals: config/sources, aggregation/timeframes, cache/archives, process memos, load APIs; indexes `src/feed/AGENTS.md`.
- `tickdata-cli/AGENTS.md` — `tickdata` clap tree, output formats, completions, diagnostics host, integration tests, and golden fixtures.
- `tickdata-module/AGENTS.md` — Emacs dynamic module defuns, plist shapes, error signaling, and library delegation.
