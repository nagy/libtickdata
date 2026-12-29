# Cache

See [bars and timeframes](bars.md) for OHLCV, bucket, and aggregation rules.

## Store layout and keys

The cache writes unrooted entries into the Nix store. There is no prune
command; `nix store gc` reclaims entries.

- A **bar entry** is one series per source definition and timeframe, named
  `tickdata-ohlcv-<duration>` (for example `tickdata-ohlcv-1h`). Its key covers
  the program id, the `ohlcv` domain, the source digest, and the timeframe
  duration plus its week anchor, so `Weeks(1)` and `Days(7)` are different
  entries.
- A **tick entry** is the parsed merged series per source, named
  `tickdata-ticks`, carrying no timeframe. It stores the symbol, skipped-row
  count, two `i64` columns (timestamp and price mantissa), and one scale for the
  whole series. It is written by explicit tick loads, not by bar loads; the
  general tick path can still map an existing entry and aggregate from page
  cache. A bar load writes only the bar entry it requested, reusing a cached
  standard lower rung when one tiles the timeframe rather than pre-warming the
  chain; eligible Parquet file sets aggregate straight from row groups without
  a tick series.
- A file-backed source's digest covers its name, kind, option table, and the
  content of every file it reads. Globs are expanded once per load so the key
  and the read name the same files. The content digest is memoized in process
  and in a durable stamp store (`TICKDATA_DIGEST_STORE`, a directory; default
  `$XDG_CACHE_HOME/tickdata/digest-stamps`, else
  `~/.cache/tickdata/digest-stamps`); a stamp mismatch falls back to a full
  hash.
- Inside one process, parsed tick series and bar series are memoized per source
  and timeframe, keyed by source digest when available (otherwise the source
  definition and expanded paths) and validated by content digest or file
  stamps. Concurrent cold reads of one key coalesce around one loader that
  yields to rayon while others wait.

Edits to a source definition or its files change the key, so old entries are
simply no longer read. An empty series is not cached. A cache read failure is a
miss, never a fatal error; a write failure warns once and suggests disabling
the cache. On Nix, a client not in `trusted-users` cannot write to the store
through the daemon and runs uncached after that warning.

## Cache controls

- `TICKDATA_DISABLE_CACHE` (any value) disables the cache globally.
- `tickdata bars --no-cache` aggregates one command directly from ticks and
  reads or writes no cache.
- With the cache disabled, the in-process memos still reuse what the process
  already parsed.

## Extent

`tickdata extent` and the bindings' `extent` read only the cached edges: the
first bar's open and the last bar's close. The CLI reports why a miss happened
rather than one generic hint:

| Cause | Meaning |
|---|---|
| `CacheDisabled` | The cache is switched off |
| `NoStore` | No Nix store is available |
| `UnknownSource` | The source is not configured |
| `NoKey` | The source's files cannot be read or hashed |
| `NoEntry` | No cached entry exists for that source and timeframe |

The CLI exits non-zero with a message naming the cause; `CacheDisabled`,
`NoKey`, and `NoEntry` include the `tickdata bars --source ... --timeframe ...`
command that populates the entry. The Emacs binding exposes only `nil` on a
miss, not the reason.
