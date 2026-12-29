# Emacs library

`tickdata.el` is a library, not a mode; it adds no modes or keybindings. It
loads the compiled dynamic module `tickdata-module` on first use and exposes
the same config, environment overrides, and Nix-store cache as the CLI.

```elisp
(require 'tickdata)

(tickdata-sources)
(tickdata-ticks "demo" 2)
(tickdata-bars "demo" "5m")
(tickdata-bars-extent "demo" "5m")
(tickdata-version)
```

## API

The configuration-taking functions accept an optional trailing `config`, a TOML
file path; `tickdata-version` takes none. When `config` is nil,
`tickdata-config-file` applies, and when that is nil the normal
`TICKDATA_CONFIG` / XDG / `~/.config` lookup runs.

| Function | Returns |
|---|---|
| `(tickdata-sources &optional config)` | List of source name strings |
| `(tickdata-ticks source &optional limit config)` | List of tick property lists |
| `(tickdata-bars source timeframe &optional config)` | List of bar property lists |
| `(tickdata-bars-extent source timeframe &optional config)` | Extent property list, or nil |
| `(tickdata-version)` | Module version string |

Tick plists have `:source`, `:symbol`, `:timestamp` (RFC 3339 string), and
`:price` (float). They have no size or side.

Bar plists have `:source`, `:symbol`, `:open-time`, `:close-time`, `:open`,
`:high`, `:low`, `:close`, `:volume`, and `:ticks`. Times are RFC 3339 strings,
decimal fields are strings with trailing zeros trimmed, and `:volume` is always
`"0"`. `tickdata-bars-extent` returns `(:source NAME :open-time TIME
:close-time TIME)`, or nil on any cache miss.

Errors from the module or configuration are re-signalled as `tickdata-error`
with a message string.

## Module path

The installed package has the flake-built module path baked into
`tickdata-module-file`. `TICKDATA_MODULE_FILE` in the environment overrides it.
While working on the Rust side, build the module and point Emacs at it:

```console
$ nix build .#tickdata-module
$ TICKDATA_MODULE_FILE=$(readlink -f result)/lib/libtickdata_module.so \
    emacs -Q -L . -l tickdata
```

If no module path is configured or the file does not exist, calling a tickdata
function signals `tickdata-error` naming the missing module.
