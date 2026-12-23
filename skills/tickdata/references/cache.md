# Bars and cache

## Aggregation

Bars are OHLCV buckets at a timeframe. Open is the first tick's price, close
the last, high and low the extremes, and `ticks` counts the ticks in the
bucket. Volume is always zero because a tick carries no size.

- Seconds through days align to the Unix epoch; weeks align to the Monday after
  it.
- Empty buckets are dropped; there are no flat placeholder bars.
- Edge timestamps snap to bucket boundaries; `close_time` is the start of the
  next bucket, not the last tick's time.
- Decimal prices keep their parsed digits. `f64` sources cross into decimal
  only at `TICK_SCALE_DP` (8 decimal places).
- Aggregation is associative over aligned buckets. A larger timeframe built
  from smaller cached rungs equals aggregating the ticks directly.

`load_bars` (used by the CLI and bindings) aggregates chained: each timeframe
is built from the largest standard rung that tiles it exactly, then aggregated
up. One cold load can therefore pre-warm `1m -> 5m -> 15m -> 1h`.

## Store layout and keys

The cache writes unrooted entries into the Nix store. There is no prune
command; `nix store gc` reclaims entries.

- A **bar entry** is one series per source definition and timeframe, named
  `tickdata-ohlcv-<duration>` (for example `tickdata-ohlcv-1h`). Its key covers
  the program id, the `ohlcv` domain, the source digest, and the timeframe
  duration plus its week anchor, so `Weeks(1)` and `Days(7)` are different
  entries.
- A **tick entry** is the parsed merged series per source, named
  `tickdata-ticks`, carrying no timeframe. It stores two `i64` columns (timestamp
  and price mantissa) and one scale for the whole series. Every bar timeframe
  for that source can map it and aggregate from page cache.
- A file-backed source's digest covers its name, kind, option table, and the
  content of every file it reads. Globs are expanded once per load so the key
  and the read name the same files. The content digest is memoized in process
  and in a durable stamp store (`TICKDATA_DIGEST_STORE`, a directory; default
  `$XDG_CACHE_HOME/tickdata/digest-stamps`); a stamp mismatch falls back to a
  full hash.
- Inside one process, parsed tick series and bar series are memoized per source
  and timeframe, validated by content digest or file stamps. Concurrent cold
  reads of one key coalesce around one loader that yields to rayon while
  others wait.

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

The CLI error for a miss names the `tickdata bars --source ... --timeframe ...`
command that populates the entry. The Python and Emacs bindings expose only
`None`/`nil` on a miss, not the reason.

## As-of reads

The Rust library's `load_bars_as_of` returns the series as it stood at an
instant: ticks strictly before the cut survive, completed bars stay unchanged,
and the straddling bucket is rebuilt from surviving ticks. A cut at a bucket
edge drops that bucket. It is a read-time view and writes no cut-specific cache
entry. It is not exposed by the CLI, Python, or Emacs bindings.
