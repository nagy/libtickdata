# crates/tickdata-cli/testdata/AGENTS.md

## Purpose

Own the committed golden fixtures and their regeneration documentation: a hand-written tick input and byte-compared bar snapshot outputs for the `files` and `demo` sources.

## Ownership

This doc owns `ticks.csv`, `golden-es-bars.csv`, `golden-demo-bars.csv`, and `README.md` under `crates/tickdata-cli/testdata/`. `tests/AGENTS.md` owns the golden test runner; the crate parent owns CLI output contracts. The `files`/`demo` behavior is owned by the `tickdata` crate and its `feed/` child.

## Local Contracts

- `ticks.csv` is the hand-written `files` input; `golden-es-bars.csv` is the output of `tickdata bars --source es --timeframe 1m --format csv`; `golden-demo-bars.csv` is the output of `tickdata bars --source demo --timeframe 15m --format csv`. `README.md` carries the produced-by table and the exact regeneration config/commands.
- Snapshot files are byte-compared by `tests/golden.rs`. Regenerate them after an intended parser, aggregator, or rendered-decimal change, then read the diff; never hand-edit a snapshot to make a failing test pass.
- The demo source is deterministic and needs no seed; the fixtures stay small and reproducible. Keep `README.md`'s config (`demo` count/interval/symbol and `es` file path) in sync with the regeneration commands.
- The flake source filter explicitly keeps paths containing `/testdata/` so CLI tests can read these fixtures at runtime; do not move or delete the directory without updating the flake filter.
- `TICKDATA_DISABLE_CACHE=1` in the regeneration recipe keeps output independent of cached entries; a new fixture must have a clear produced-by row and regeneration step.

## Work Guidance

- Change fixtures only with the matching intentional code change; regenerate using the `README.md` recipe from the repository root (the recipe `cd`s into `crates/tickdata-cli/testdata/` before invoking `tickdata`), then review the diff before committing.
- Add a new snapshot by extending the config/commands in `README.md`, adding a `golden.rs` comparison, and adding a produced-by table row; keep its path under `/testdata/`.
- Do not trim/reformat committed snapshots by hand or via formatters; their bytes are the assertion.
- Keep fixture files small and deterministic (prefer the demo source or a compact hand-written tick CSV).

## Verification

- `nix develop -c cargo test -p tickdata-cli --test golden` — byte comparison against the committed snapshots.
- `nix develop -c cargo test -p tickdata-cli` — full CLI suite.
- `nix flake check` — workspace gate; also verifies the filtered source retains testdata.

## Child DOX Index

No child docs. The golden test runner is owned by `../tests/AGENTS.md`; fixture input/output behavior is owned by `crates/tickdata/`.
