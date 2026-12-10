# libtickdata

Tick data behind one interface, configured by the user rather than baked into
the library. A source definition picks a *kind* and passes the rest of its
table to that kind, so how a feed is parsed can change without changing the
`Tick` every consumer sees.

The repository ships the same core through these paths:

| Path | Deliverable |
|---|---|
| `crates/tickdata` | Rust library: `Tick`, `Config`, `TickSource` |
| `crates/tickdata-cli` | `tickdata` command |
| `crates/tickdata-py` | Python extension module, built as a wheel with maturin |
| `crates/tickdata-module` | Emacs dynamic module, wrapped by `libtickdata.el` |
| `libtickdata.el` | Emacs library, package `libtickdata` (no modes, no keybindings) |

## Configuration

Defaults to `$XDG_CONFIG_HOME/tickdata/config.toml`, then
`~/.config/tickdata/config.toml`. `TICKDATA_CONFIG` or `--config` names
another file.

```toml
[sources.demo]
kind = "demo"
symbol = "ES"
count = 3
interval_ms = 1000
```

`kind` selects the Rust implementation; every other key is passed to it
untouched. The only kind today is `demo`, a deterministic synthetic feed used
by the tests and bindings.

Environment variables override the file and can define sources the file does
not mention:

| Variable | Effect |
|---|---|
| `TICKDATA_CONFIG` | config file path |
| `TICKDATA_SOURCES` | comma-separated source names to keep; empty keeps all |
| `TICKDATA_DEFAULT_SOURCE` | source used when the caller names none |
| `TICKDATA_SOURCE_<NAME>__KIND` | set or create a source kind |
| `TICKDATA_SOURCE_<NAME>__<OPTION>` | set one option as a string |

`<NAME>` is the configured source name upper-cased with non-alphanumeric
characters replaced by `_`. A source created from the environment alone gets
the lower-cased name, so `TICKDATA_SOURCE_MY_FEED__KIND=demo` creates `my_feed`.

## Command line

```console
$ tickdata sources
demo	demo
$ tickdata ticks --source demo --limit 2
{"source":"demo","symbol":"DEMO","timestamp":"2024-01-01T00:00:00Z","price":100.0,"size":1.0}
{"source":"demo","symbol":"DEMO","timestamp":"2024-01-01T00:00:01Z","price":100.25,"size":1.0}
$ tickdata config
```

`--format table` renders tab-separated columns with a header. Diagnostics go to stderr and honour
`RUST_LOG`; tick data goes to stdout.

## Python

```console
$ nix build .#tickdata-py
$ python -c 'import tickdata; print(tickdata.ticks("demo", 1))'
```

`tickdata.ticks(source=None, limit=None, config=None)` returns
`tickdata.Tick` objects with read-only `symbol`, `timestamp` (RFC 3339),
`price` and `size` attributes. `tickdata.sources(config=None)` lists names.
The wheel is at `result/dist/*.whl`.

## Emacs

The Elisp library loads the compiled dynamic module on first use:

```elisp
(require 'libtickdata)
(libtickdata-sources)                 ; ("demo")
(libtickdata-ticks "demo" 2)          ; ((:source "demo" :symbol "DEMO" ...) ...)
```

The installed package carries the module path from its flake build. While
hacking on the Rust side, build the module and point the loader at it:

```console
$ nix build .#tickdata-module
$ TICKDATA_MODULE_FILE=$(readlink -f result)/lib/libtickdata_module.so emacs -Q -L . -l libtickdata
```

`libtickdata-config-file` and the `TICKDATA_*` variables select the configuration,
exactly as for the CLI.

## Development

```console
$ nix develop            # Rust, Python and the formatter
$ nix develop .#emacs    # Emacs, for Elisp work
$ nix flake check        # cargo tests, clippy, doctests, wheel import, ERT, lint
$ nix fmt                # nixfmt, rustfmt, taplo
$ nix build              # CLI, also `nix build .#tickdata-cli`
$ nix build .#tickdata-doc
$ nix build .#libtickdata
```

Rust formatting comes from `common.flakeModules.treefmt` and the edition from
`Cargo.toml`; keep both out of a repo-local `rustfmt.toml`, and let nixpkgs pin
the compiler.

## License

AGPL-3.0-or-later. See `LICENSE`.
