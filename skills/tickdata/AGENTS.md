# skills/tickdata/AGENTS.md

## Purpose

Own the agent-facing `tickdata` skill and its reference documents: the concise core model/quick commands, plus task-specific references for config/sources, CLI, bars/timeframes, cache, and Emacs.

## Ownership

This doc owns `skills/tickdata/SKILL.md` and `skills/tickdata/references/*.md`. The CLI contract is owned by `crates/tickdata-cli/`, library/config/cache/bars contracts by `crates/tickdata/`, and Emacs contracts by the root `tickdata.el` plus `crates/tickdata-module/` and `test/`. Packaging lives in the root `flake.nix` (`installAgentSkills`, source filter retaining `/skills/`).

## Local Contracts

- `SKILL.md` keeps its YAML front matter (`name: tickdata`, description) and its sections: core model, quick commands, and the reference links. The references are `config.md`, `cli.md`, `bars.md`, `cache.md`, and `emacs.md`, each loaded for its task.
- Keep skill claims aligned with the current implementation: source kinds/config fields/env variables, CLI commands/flags/output formats/exit behavior, timeframe grammar and bucket/cache rules, extent miss causes, and Emacs function signatures/plist fields/error type. Update the skill in the same change as any behavior it documents.
- Examples must be real commands that run against a configured workspace/config; keep them copy-pasteable and avoid machine-local paths. The skill documents the `tickdata` CLI/library, not unexposed APIs (for example `load_bars_as_of` is Rust-only per `bars.md`).
- Packaging expects `skills/tickdata/SKILL.md` at this repository path; the flake source filter keeps `/skills/` files and directories, and `installAgentSkills` installs the skill under `share/skills/<package>/tickdata/`. Do not rename or remove the skill directory without updating `flake.nix`.
- Keep `README.org` as the user-facing reference; the skill can summarize and link but must not contradict it.

## Work Guidance

- When changing CLI flags/output, config/options/env vars, cache behavior, or Emacs functions, update every affected reference and `SKILL.md` example in the same change.
- Update `references/config.md` for new kinds/options/column aliases/environment variables; `references/cli.md` for commands/formats/errors; `references/bars.md` for timeframe/aggregation/as-of rules; `references/cache.md` for keys/controls/extent misses; `references/emacs.md` for API/plists/module path.
- Verify changed commands manually against a temp config and deterministic demo source; do not add examples that depend on network data.
- Keep prose concise and operational; prefer tables for flags/options and short commands for workflows.

## Verification

- `nix build .#tickdata-cli` — verifies the package/install hook that installs the skill from `skills/tickdata/SKILL.md`.
- `nix flake check` — workspace gate; also run the examples you change against a temp config/demo source.
- `nix build .#tickdata-doc` / `nix build .#tickdata-emacs` — adjacent docs and Elisp package builds when references touch those surfaces.
- No dedicated skill-example test exists in this repo; treat changed examples as manual verification until one is added.

## Child DOX Index

No child docs. `references/` holds task-specific reference files owned by this doc; all behavior contracts live under `crates/`, the root `tickdata.el`, and `test/`.
