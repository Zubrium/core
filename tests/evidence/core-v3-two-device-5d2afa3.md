# Two-device SQLite shard comparison: 5d2afa3

Runtime and test checkout: `5d2afa3`. Mac16,12, 10 logical CPUs, 16 GiB RAM.
`diskutil list physical` identified internal disk0 and external USB disk4.
The test verified distinct filesystem devices 16777234 and 16777240.
The catalog and shard A used disk0; shard B used disk4. CPU and memory were
shared. This is a two-device, single-host test, not MultiNode or MultiZone.

Run `d4dbc97a2ed34563a2760541b23c8cc4` created only
`/private/tmp/core-shard-qa-d4dbc97a2ed34563a2760541b23c8cc4-a` and
`/Volumes/Data/core-shard-qa-d4dbc97a2ed34563a2760541b23c8cc4-b`.
Each contained named SQLite databases and sidecars. No listeners were opened.
The test removed its named files and empty roots; a separate filesystem check
confirmed both roots absent. Exit 0, 18/18 cells passed, zero overflow.

16 workers; 80% reads, 20% CAS writes; three alternating 10-second rounds per
cell; GOMAXPROCS=2. Values are medians, latency is the histogram upper bound.

| Budget | Layout | Operations/s | p95 ms | p99 ms | CPU s |
|---|---|---:|---:|---:|---:|
| Total | A | 34120.31 | 2.3 | 2.6 | 18.46 |
| Total | B | 21390.13 | 3.7 | 4.0 | 11.53 |
| Total | A+B | 28248.32 | 5.0 | 5.4 | 16.51 |
| Per shard | A | 32929.99 | 2.4 | 2.7 | 18.39 |
| Per shard | B | 21598.98 | 3.6 | 4.0 | 11.54 |
| Per shard | A+B | 28483.31 | 5.0 | 5.4 | 16.58 |

Fixed total: eight connections split across shards. Fixed per-shard: four
connections per shard. The catalog has four connections in both cases.
These measurements do not show linear scaling; the devices differ in speed.
Log SHA-256: `6bab0e35213c96c95ce1b1e0350ca8223b474cee324b49258718bb3bb6a8f5ae`.

```sh
CORE_QA_SHARD_RUN_ID=d4dbc97a2ed34563a2760541b23c8cc4 \
CORE_QA_SHARD_DISK_A=/private/tmp/core-shard-qa-d4dbc97a2ed34563a2760541b23c8cc4-a \
CORE_QA_SHARD_DISK_B=/Volumes/Data/core-shard-qa-d4dbc97a2ed34563a2760541b23c8cc4-b \
GOMAXPROCS=2 python3 tests/run.py e2e --package ./infrastructure/db/repositories --run '^TestSQLitePhysicalShardScale$' --verbose
```
