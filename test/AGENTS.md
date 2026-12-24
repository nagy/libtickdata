# test/AGENTS.md

## Purpose

Own the ERT suite for the root `tickdata.el` Lisp library: the public function surface, property-list shapes, error signaling, and module loading against the compiled dynamic module.

## Ownership

This doc owns `test/tickdata-test.el`. The root owns `tickdata.el`; the `tickdata-module` crate owns the Rust defuns/plists; `crates/tickdata/` owns config, bars, cache, and value semantics. The flake's `nagy.common` Emacs module owns package build and ERT execution.

## Local Contracts

- Tests require `tickdata` and drive the compiled dynamic module. The package build substitutes `@TICKDATA_MODULE@` in `tickdata.el`; from a checkout set `TICKDATA_MODULE_FILE` to the built `libtickdata_module.so` (or configure `tickdata-module-file`). The loader contract is that a missing module path or file signals `tickdata-error` naming the missing module; the current suite exercises normal configured loading, so add a loader test when touching path resolution.
- `tickdata.el` stays a library: no modes, no keybindings, no entry library layer. Current tests cover `tickdata-sources`, `tickdata-ticks`, `tickdata-bars`, `tickdata-bars-extent`, and `tickdata-version` through the same `tickdata--call` wrapper users call.
- Expected shapes: sources are strings; ticks are property lists with `:source`, `:symbol`, `:timestamp` (RFC 3339 string), `:price` number — no `:size` and no `:side` key (current ERT asserts `:size` absence; add `:side` when touching tick plists); bars are property lists with `:source`, `:symbol`, `:open-time`, `:close-time`, `:open`, `:high`, `:low`, `:close`, `:volume`, `:ticks`, where decimals are strings with trailing zeros trimmed and volume is `"0"`; extent is `(:source NAME :open-time TIME :close-time TIME)` or `nil` on any cache miss; version is a string.
- Error contracts: module/configuration/source failures are wrapped as `tickdata-error` with the module's message preserved. Current ERT asserts the condition type and message substring for invalid timeframe and unknown source; negative/unusable limits and missing-module errors are wrapper contracts to cover when touching those paths.
- Tests use temporary config files (`make-temp-file`/temp dirs) with deterministic `demo` sources. Restore environment changes (`TICKDATA_DISABLE_CACHE` in the extent miss test) with `unwind-protect`; do not depend on the user's config. A test that exercises cache behavior must isolate itself with a scratch store or `TICKDATA_DISABLE_CACHE` rather than rely on ambient cache entries and host environment.

## Work Guidance

- Add an ERT test for every new or changed Lisp-visible function, property-list key/type, error condition, or module-loading behavior; keep tests at the `tickdata-*` wrapper level, not just the raw module.
- Use temporary config files and deterministic `demo` options; restore environment variables with `unwind-protect` and avoid fixed temp paths.
- When adding an Elisp API, update root `tickdata.el`, `README.org`, and the matching `skills/tickdata/references/emacs.md` section together with the test.
- Keep the library mode-free and keybinding-free; do not add interactive commands to satisfy a test.
- Build the module before running ERT manually:

  ```
  nix build .#tickdata-module
  TICKDATA_MODULE_FILE=$(readlink -f result)/lib/libtickdata_module.so \
    emacs -Q -L . -L test -l test/tickdata-test.el -f ert-run-tests-batch-and-exit
  ```

## Verification

- `nix flake check` — the workspace gate, including the Elisp package build and ERT suite through the common Emacs flake module.
- `nix build .#tickdata-emacs` — Elisp package with module path substituted and ERT check.
- `nix develop .#emacs` — Emacs shell for manual ERT runs; use the `TICKDATA_MODULE_FILE` command above with a built module.

## Child DOX Index

No child docs. Root `tickdata.el` behavior is owned by the root; the Rust module surface is owned by `crates/tickdata-module/AGENTS.md`.
