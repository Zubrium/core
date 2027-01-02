# SQLite physical shard comparison: 7c1fbeee

Runtime: 549ab2a; test: the accompanying TestSQLitePhysicalShardScale.
Mac16,12, 10 logical CPUs, 16 GiB RAM. Filesystem devices 16777234 and
16777240 were verified distinct: internal disk0 and USB disk4. The catalog
stayed on A. CPU and memory were shared. Layouts AB, ABAB and ABABABAB
place 2, 4 and 8 databases across the same two devices; this does not establish
four or eight independent failure domains.

16 workers, 80% reads and 20% CAS writes, three alternating 10-second rounds
per cell, GOMAXPROCS=2. Values below are medians. Latency is the histogram
upper bound. All 30/30 cells passed, final revisions matched, zero overflow.
The raw measurements are in [CSV](core-v3-physical-shards-7c1fbeee.csv).

| Budget | Layout | Operations/s | p95 ms | p99 ms | CPU s |
|---|---|---:|---:|---:|---:|
| Total | A | 34143.37 | 2.3 | 2.6 | 18.44 |
| Total | B | 21673.50 | 3.6 | 4.0 | 11.53 |
| Total | AB | 28704.46 | 5.0 | 5.4 | 16.63 |
| Total | ABAB | 30016.85 | 4.3 | 7.5 | 18.05 |
| Total | ABABABAB | 29676.09 | 3.4 | 8.3 | 18.20 |
| Per shard | A | 31513.77 | 2.5 | 2.9 | 18.41 |
| Per shard | B | 20542.00 | 3.9 | 4.3 | 11.55 |
| Per shard | AB | 25449.31 | 5.5 | 6.1 | 16.84 |
| Per shard | ABAB | 27492.25 | 4.4 | 8.1 | 17.97 |
| Per shard | ABABABAB | 28011.72 | 3.6 | 8.8 | 18.14 |

Total: 32 connections divided among shards. Per shard: four connections
per shard. The catalog had four connections. This closed-loop repository
benchmark is not the Core Balanced HTTP workload. More shards did not
outperform the faster single device in these conditions.

Run-owned roots:
`/private/tmp/core-shard-qa-7c1fbeee6de3443da849a5a4e29cd5c3-a` and
`/Volumes/Data/core-shard-qa-7c1fbeee6de3443da849a5a4e29cd5c3-b`.
The test removed named files and empty directories; a separate check confirmed
both roots absent. No listeners were opened. Full log SHA-256:
`face9da43fb3a27673b4cd6c46043a266fde1224ed854b5903008b23fe8b75e4`.

```sh
CORE_QA_SHARD_RUN_ID=7c1fbeee6de3443da849a5a4e29cd5c3 \
CORE_QA_SHARD_DISK_A=/private/tmp/core-shard-qa-7c1fbeee6de3443da849a5a4e29cd5c3-a \
CORE_QA_SHARD_DISK_B=/Volumes/Data/core-shard-qa-7c1fbeee6de3443da849a5a4e29cd5c3-b \
GOMAXPROCS=2 python3 tests/run.py e2e --package ./infrastructure/db/repositories --run '^TestSQLitePhysicalShardScale$' --verbose
```
