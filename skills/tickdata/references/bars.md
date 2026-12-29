# Bars and timeframes

Bars are OHLCV buckets at a timeframe. Open is the first tick's price, close
the last, high and low the extremes, and `ticks` counts the ticks in the
bucket. Volume is always zero because a tick carries no size.

## Timeframes

Accepted forms:

- count plus unit: `30s`, `1m`, `5m`, `15m`, `1h`, `4h`, `1d`, `1w`
- label form: `M15`, `H1`, `D1`, `W1` (uppercase unit letter, then count)

Zero counts and unknown units are rejected.

## Buckets and aggregation

- Seconds through days align to the Unix epoch; weeks align to the Monday after
  it.
- Empty buckets are dropped; there are no flat placeholder bars.
- `open_time` is the bucket start and `close_time` is the start of the next
  bucket, not the last tick's time.
- A stream must be ascending; a tick that lands in an already-closed bucket is
  late and is dropped. File sources sort first.
- Decimal prices keep their parsed digits. `f64` sources cross into decimal
  only at `TICK_SCALE_DP` (8 decimal places). Bars rescale values to at least
  5 decimal places (`BAR_SCALE_DP`) without rounding; output trims trailing
  zeros.
- Aggregation is associative over aligned buckets. A larger timeframe built
  from smaller cached rungs equals aggregating the ticks directly.

`load_bars` (used by the CLI and bindings) reuses the largest cached standard
lower rung that tiles the requested timeframe exactly, then aggregates it up. A
cold miss aggregates directly and stores only the requested timeframe; it does
not pre-warm other rungs or write a tick entry. Parquet file sets that prove a
simple schema, one constant symbol, and clean sorted disjoint rows aggregate
straight from row groups into bars.

## As-of reads

The Rust library's `load_bars_as_of` returns the series as it stood at an
instant: ticks strictly before the cut survive, completed bars stay unchanged,
and the straddling bucket is rebuilt from surviving ticks. A cut at a bucket
edge drops that bucket. It is a read-time view and writes no cut-specific cache
entry. It is not exposed by the CLI or Emacs binding.
