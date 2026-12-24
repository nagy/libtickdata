# crates/tickdata-module/AGENTS.md

## Purpose

Own the Emacs dynamic module that exposes configured `tickdata` sources to Lisp: the `tickdata-module` feature, `sources`/`ticks`/`bars`/`bars_extent`/`version` defuns, and the property-list result/error shapes consumed by the root `tickdata.el`.

## Ownership

This doc owns `src/lib.rs` and the module's Lisp-visible Rust surface. The root owns `tickdata.el` (the Lisp library API, module loading, docstrings, and `tickdata-error` wrapping); `test/AGENTS.md` owns its ERT suite; the `tickdata` crate owns config, source, bar, cache, and value behavior. This crate adds a thin binding layer and duplicates none of that logic.

## Local Contracts

- The crate builds a `cdylib`/`rlib` dynamic module (`libtickdata_module.so`) with module name `tickdata-module`; `#[defun] fn sources/ticks/bars/bars_extent/version` becomes `tickdata-module-sources`, etc. The module provides the feature `tickdata-module`, marks `plugin_is_GPL_compatible!`, and denies unsafe code.
- Defuns stay in `src/lib.rs` and delegate to `tickdata`: `Config::load_from` with the optional config path, `select_source` for default selection, `parse_timeframe` (default `"1m"`), `build_source`/`take` for ticks, `load_bars` for bars, and `bars_extent` for cached edges. Do not reimplement aggregation, config parsing, cache logic, or timeframe parsing here.
- Returned tick plists have `:source`, `:symbol`, `:timestamp` (RFC 3339 string), and `:price` (float); they have no size or side. Returned bar plists have `:source`, `:symbol`, `:open-time`, `:close-time`, `:open`, `:high`, `:low`, `:close`, `:volume`, and `:ticks`; times are RFC 3339 strings, decimal fields are strings with trailing zeros trimmed (`:volume` is `"0"`), and `:ticks` is the tick count. `bars_extent` returns `(:source NAME :open-time TIME :close-time TIME)` or `nil` on any cache miss. `version` returns the crate version string.
- Failures are signaled through `env.signal("error", (message,))` with the library's formatted error (or the limit/invalid-timeframe message). `tickdata.el` catches that condition and re-signals `tickdata-error` with the same message; do not introduce a separate module-local error condition.
- Negative/overflowing `limit` values signal an error naming the expected non-negative limit. Missing/unknown sources and invalid timeframes signal the library/clap-equivalent message rather than returning partial lists.
- The installed Elisp package gets the built module path from the flake: `postPatch` substitutes `@TICKDATA_MODULE@` in `tickdata.el` with `${config.packages.tickdata-module}/lib/libtickdata_module.so`. Development overrides use `TICKDATA_MODULE_FILE` or `tickdata-module-file`; keep `tickdata.el`'s `declare-function` names/arities aligned with these defuns.
- The module does not add modes, keybindings, or an entry library layer; `tickdata.el` remains a library.

## Work Guidance

- Add or change a defun in `src/lib.rs` together with its `declare-function`, wrapper, docstring, and error handling in root `tickdata.el`, plus README/skill reference updates and an ERT test.
- Keep the property-list keys and value types exact across module, `tickdata.el`, README, and skill references; prices in ticks are floats while bar decimals stay strings.
- Keep the binding thin: pass the config path through to `Config::load_from`, use library operations, and convert errors to `error` signals with helpful messages.
- Preserve the module name/feature (`tickdata-module`) and flake path substitution; a path or library-name change must update `flake.nix`, `tickdata.el`, and the skill/README.
- Do not install a `tracing` subscriber in the module; library diagnostics are not a Lisp-hosted subscriber, and user-facing failures belong in signaled errors.

## Verification

- `nix flake check` — workspace gate; builds the module and runs the Emacs package/ERT checks.
- `nix develop -c cargo test -p tickdata-module` — compiles the default workspace member (the binding has no Rust unit tests beyond compilation).
- `nix build .#tickdata-module` — packaged dynamic module.
- `nix build .#tickdata-emacs` — Elisp package with the module path substituted and ERT check.

## Child DOX Index

No child docs. The Lisp wrapper and ERT suite are owned by the root and `test/AGENTS.md`.
