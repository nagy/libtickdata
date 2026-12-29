# crates/tickdata-cli/tests/AGENTS.md

## Purpose

Own the CLI integration tests that spawn the real `tickdata` binary: command/output/config/cache/extent/completion behavior and the byte-compared golden snapshot checks.

## Ownership

This doc owns `tests/cli.rs` and `tests/golden.rs`. `testdata/AGENTS.md` owns the fixture files and regeneration recipe; the crate parent owns the CLI contract and environment format; the `tickdata` crate owns library behavior.

## Local Contracts

- Tests invoke the real binary via `CARGO_BIN_EXE_tickdata`, write temporary configs with `tempfile`, and assert stdout, stderr, and exit status. Do not call internal functions as a substitute for a binary-level contract test.
- Golden tests remove `TICKDATA_DISABLE_CACHE`, `TICKDATA_DIGEST_STORE`, and `RUST_LOG`; they leave caching enabled and the store/config environment otherwise ambient, so under local `cargo test` they can use the ambient store/digest cache and `TICKDATA_*` config variables. Tests that exercise caching set `NIX_STORE_DIR` to a temp store and remove `TICKDATA_DISABLE_CACHE` (e.g. `a_warm_run_reports_the_rows_the_cold_one_skipped`), but do not isolate every environment variable. New tests that depend on cache or config must set a temp `NIX_STORE_DIR` and `TICKDATA_DIGEST_STORE` and clear ambient `TICKDATA_*`/log variables rather than assume the machine's real store or config.
- Golden tests byte-compare `testdata/golden-es-bars.csv` and `testdata/golden-demo-bars.csv` against real binary output and check the demo tick JSON shape (`source`, `symbol`, `timestamp`, `price`, no `size`/`side`). They are the intended guard against unintended parser/aggregator/decimal-rendering changes.
- `tests/cli.rs` covers JSON/table/CSV defaulting, `--json`/`--format`, exact decimal tick rendering, `sources`/`config` output, default-source selection, completions without config loading, cache round trips and skipped-row preservation, extent hit/miss/cache-off messages, invalid timeframe errors, and failed stdout writes. Keep these contracts covered as flags change.
- Tests that need cache isolation use a per-test temp `NIX_STORE_DIR`; golden and output-shape tests deliberately clear cache toggles/digest/log variables but still run with the ambient store/config environment. Environment changes are per-process `Command` configuration, never implicit shared state; new cache-sensitive tests must isolate as above.

## Work Guidance

- Add a binary-level test in `tests/cli.rs` for each new/changed subcommand, flag, output format, error path, or completion behavior; use a temp config and a temp cache store when relevant.
- When an intended library/CLI change moves golden output, update the fixture through the regeneration recipe in `testdata/AGENTS.md`, inspect the diff, and keep the test change explicit. Never hand-edit snapshots to make tests pass.
- Keep tests deterministic across terminal vs piped stdout; set `--format` when asserting a format that differs from piped CSV.
- Preserve environment isolation and clear host-specific `TICKDATA_*`/`NIX_STORE_DIR` variables for byte-sensitive checks.

## Verification

- `nix flake check` — workspace gate.
- `nix develop -c cargo test -p tickdata-cli` — CLI and golden suites.
- `nix develop -c cargo test -p tickdata-cli --test cli` — integration behavior.
- `nix develop -c cargo test -p tickdata-cli --test golden` — byte-compared snapshots.

## Child DOX Index

No child docs. Golden fixture ownership and regeneration live in `../testdata/AGENTS.md`.
