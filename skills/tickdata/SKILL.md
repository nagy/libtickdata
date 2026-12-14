---
name: tickdata
description: >
  Use when working with the `tickdata` CLI, its Python extension module, or its
  Emacs package to read configured tick sources, aggregate OHLCV bars, check
  cached extents, or configure demo and file-backed feeds.
---

# tickdata

`tickdata` turns configured tick sources into ticks and OHLCV bars. The CLI,
Python module, and Emacs library share one TOML config, one set of `TICKDATA_*`
environment overrides, and the Nix-store cache.

## Core model

- One `[sources.<name>]` table selects a `kind`; every other key is an option
  of that kind. Current kinds: `demo` (deterministic synthetic ticks) and
  `files` (CSV or Parquet).
- A tick has `symbol`, `timestamp`, and `price`. It has no size or side; bar
  volume is always zero.
- A bar has exact decimal prices rendered as strings and a `ticks` count.
- Timeframes are a count and unit (`30s`, `1m`, `5m`, `1h`, `4h`, `1d`, `1w`)
  or a label (`M15`, `H1`, `D1`, `W1`).
- Buckets align to the Unix epoch for seconds through days and to Monday for
  weeks. Empty buckets are dropped.
- The Nix-store cache is transparent: a hit returns the same series a direct
  aggregation would produce.

## Quick commands

```bash
tickdata --config ./config.toml sources
tickdata --config ./config.toml ticks --source demo --limit 3
tickdata --config ./config.toml bars --source demo --timeframe 5m --format csv
tickdata --config ./config.toml extent --source demo --timeframe 5m
tickdata --config ./config.toml config --json
```

## References

- [Configuration and sources](references/config.md) — file lookup, `demo`,
  `files`, column rules, and environment variables.
- [CLI](references/cli.md) — commands, flags, output formats, logging, and
  errors.
- [Bars and cache](references/cache.md) — bucket rules, cache keys, extents,
  invalidation, and disabling the cache.
- [Python](references/python.md) — wheel API, object fields, and errors.
- [Emacs](references/emacs.md) — `tickdata.el` functions, module path, and
  property lists.
