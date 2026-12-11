# Golden fixtures

Committed output of the real `tickdata` binary, byte-compared by
`tests/golden.rs`. They exist to make an unintended change to the parser, the
aggregator or the rendered decimals fail loudly.

| File | Produced by |
|---|---|
| `ticks.csv` | hand-written input for the `files` source |
| `golden-es-bars.csv` | `tickdata bars --source es --timeframe 1m --format csv` |
| `golden-demo-bars.csv` | `tickdata bars --source demo --timeframe 15m --format csv` |

The demo source is deterministic, so the snapshots need no seed.

Regenerate after an intended change, then read the diff:

```console
$ config=$(mktemp)
$ cat > "$config" <<TOML
[sources.demo]
kind = "demo"
symbol = "ES"
count = 200
interval_ms = 1000

[sources.es]
kind = "files"
path = "$PWD/crates/tickdata-cli/testdata/ticks.csv"
TOML
$ cd crates/tickdata-cli/testdata
$ TICKDATA_DISABLE_CACHE=1 tickdata --config "$config" bars \
    --source es --timeframe 1m --format csv > golden-es-bars.csv
$ TICKDATA_DISABLE_CACHE=1 tickdata --config "$config" bars \
    --source demo --timeframe 15m --format csv > golden-demo-bars.csv
```
