# DOX framework

- DOX is highly performant AGENTS.md hierarchy installed here
- Agent must follow DOX instructions across any edits

## Core Contract

- AGENTS.md files are binding work contracts for their subtrees
- Work products, source materials, instructions, records, assets, and durable docs must stay understandable from the nearest applicable AGENTS.md plus every parent AGENTS.md above it

## Read Before Editing

1. Read the root AGENTS.md
2. Identify every file or folder you expect to touch
3. Walk from the repository root to each target path
4. Read every AGENTS.md found along each route
5. If a parent AGENTS.md lists a child AGENTS.md whose scope contains the path, read that child and continue from there
6. Use the nearest AGENTS.md as the local contract and parent docs for repo-wide rules
7. If docs conflict, the closer doc controls local work details, but no child doc may weaken DOX

Do not rely on memory. Re-read the applicable DOX chain in the current session before editing.

## Update After Editing

Every meaningful change requires a DOX pass before the task is done.

Update the closest owning AGENTS.md when a change affects:

- purpose, scope, ownership, or responsibilities
- durable structure, contracts, workflows, or operating rules
- required inputs, outputs, permissions, constraints, side effects, or artifacts
- user preferences about behavior, communication, process, organization, or quality
- AGENTS.md creation, deletion, move, rename, or index contents

Update parent docs when parent-level structure, ownership, workflow, or child index changes. Update child docs when parent changes alter local rules. Remove stale or contradictory text immediately. Small edits that do not change behavior or contracts may leave docs unchanged, but the DOX pass still must happen.

## Hierarchy

- Root AGENTS.md is the DOX rail: project-wide instructions, global preferences, durable workflow rules, and the top-level Child DOX Index
- Child AGENTS.md files own domain-specific instructions and their own Child DOX Index
- Each parent explains what its direct children cover and what stays owned by the parent
- The closer a doc is to the work, the more specific and practical it must be

## Child Doc Shape

- Create a child AGENTS.md when a folder becomes a durable boundary with its own purpose, rules, responsibilities, workflow, materials, or quality standards
- Work Guidance must reflect the current standards of the project or user instructions; if there are no specific standards or instructions yet, leave it empty
- Verification must reflect an existing check; if no verification framework exists yet, leave it empty and update it when one exists

Default section order:
- Purpose
- Ownership
- Local Contracts
- Work Guidance
- Verification
- Child DOX Index

## Style

- Keep docs concise, current, and operational
- Document stable contracts, not diary entries
- Put broad rules in parent docs and concrete details in child docs
- Prefer direct bullets with explicit names
- Do not duplicate rules across many files unless each scope needs a local version
- Delete stale notes instead of explaining history
- Trim obvious statements, repeated rules, misplaced detail, and warnings for risks that no longer exist

## Project Rails

- `libtickdata` puts tick data behind one interface: a configured source `kind` produces `Tick`s, and the crate aggregates them into cached OHLCV bars. The workspace ships the `tickdata` Rust library, the `tickdata` command (`tickdata-cli`), and the Emacs dynamic module (`tickdata-module`) wrapped by the root `tickdata.el`. Rust 1.95, edition 2024, license AGPL-3.0-or-later.
- Read `README.org` for the user-facing configuration, CLI, bars, cache, and Emacs workflows; read each source file's module docstring for its own design and invariants. Module docstrings win over these guides.
- `tickdata.el` is a library, not a mode: it adds no modes and no keybindings. It loads the compiled module on first use, exposes `tickdata-*` functions, and re-signals module/configuration failures as `tickdata-error`.
- The workspace gate is `nix flake check`: cargo tests, clippy, doctests, ERT, and lint. Run it before handoff. `nix fmt` runs nixfmt, rustfmt, and taplo through the common flake module.
- `nix develop`, then `cargo test` is the fast loop; the default members are `crates/tickdata`, `crates/tickdata-cli`, and `crates/tickdata-module` (see root `Cargo.toml`). Use `nix develop .#emacs` for Elisp work.
- `nix build` builds the CLI; `nix build .#tickdata-cli`, `.#tickdata-doc`, `.#tickdata-module`, and `.#tickdata-emacs` build the named outputs.
- Formatting configuration lives in the `nagy/common` flake modules, not in a repo-local `rustfmt.toml`; let nixpkgs pin the compiler.
- Root owns repo-level files directly: `README.org`, `Cargo.toml`, `Cargo.lock`, `flake.nix`, `flake.lock`, `tickdata.el`, `LICENSE`, `.gitignore`, and this rail. The `crates`, `test`, and `skills` subtrees are owned through their child AGENTS.md files.

## Closeout

1. Re-check changed paths against the DOX chain
2. Update nearest owning docs and any affected parents or children
3. Refresh every affected Child DOX Index
4. Remove stale or contradictory text
5. Run existing verification when relevant
6. Report any docs intentionally left unchanged and why

## User Preferences

- Record durable behavior changes here or in the relevant child AGENTS.md.
- Commit messages carry a conventional type (`feat`, `fix`, `refactor`, `docs`, `style`) with a module scope when the change belongs to one: `feat(module): …`, `docs: …`, `style: …`. Use one semantic commit per change.
- Run `nix fmt` before committing.
- Keep `README.org`, the agent skill, and binding docs current when CLI, config, or public library behavior changes.
- Keep AGENTS.md docs concise, current, and operational; delete stale notes rather than explaining history.

## Child DOX Index

The root owns the repo-level files listed in Project Rails, including `tickdata.el`. These direct children own their subtrees:

- `crates/AGENTS.md` — workspace crates, cross-crate boundaries, shared Rust conventions, and the per-crate child index.
- `test/AGENTS.md` — the ERT suite for `tickdata.el`, module-path setup, and cache/environment test rules.
- `skills/tickdata/AGENTS.md` — the agent skill and its reference docs, kept aligned with the current CLI/library/Emacs behavior.
