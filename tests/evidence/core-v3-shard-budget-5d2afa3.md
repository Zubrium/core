# Core SQLite shard budgets, 5d2afa3

Runtime `5d2afa3`; Mac M4, 10 logical CPUs, 16 GiB, GOMAXPROCS=2. All databases on the same external SSD. This is logical scaling, not physical MultiDisk or MultiNode. Each cell has three 10 s rounds, 16 workers, 80% reads and 20% CAS writes. The catalog has 4 connections. Total budget: 32 shard connections; per-shard budget: 4 each.

| Budget | Shards | Median ops/s | p95 / p99 upper ms | CPU s | Errors / overflow |
|---|---:|---:|---:|---:|---:|
| total | 1 | 21411.52 | 3.7 / 4.1 | 11.57 | 0 / 0 |
| total | 2 | 27125.89 | 3.8 / 5.3 | 16.35 | 0 / 0 |
| total | 4 | 27244.89 | 3.5 / 6.3 | 17.07 | 0 / 0 |
| total | 8 | 28011.12 | 3.0 / 5.6 | 18.43 | 0 / 0 |
| total | 16 | 29288.24 | 2.6 / 4.8 | 18.68 | 0 / 0 |
| total | 32 | 29776.65 | 2.5 / 5.1 | 18.23 | 0 / 0 |

Raw [total log](core-v3-shard-budget-total-5d2afa3.log), SHA-256 `85e69fc2ebbbf3d66857734510b37829a2e24f3cbffee42a1a7825852272e9fd`, run `3660f1efae48451da0d8e736598ea36d`.
| per-shard | 1 | 19356.44 | 4.2 / 4.6 | 11.47 | 0 / 0 |
| per-shard | 2 | 23776.69 | 4.5 / 5.9 | 16.46 | 0 / 0 |
| per-shard | 4 | 24372.60 | 3.7 / 6.6 | 17.61 | 0 / 0 |
| per-shard | 8 | 24688.63 | 3.4 / 7.2 | 18.48 | 0 / 0 |
| per-shard | 16 | 26806.93 | 3.1 / 5.9 | 19.21 | 0 / 0 |
| per-shard | 32 | 26782.61 | 2.9 / 5.6 | 18.68 | 0 / 0 |

Raw [per-shard log](core-v3-shard-budget-per-shard-5d2afa3.log), SHA-256 `066b8eb8ee46ea64d3338260b1db051f42965216b4f33bc77b4f929982f1590d`, run `9e8372035c9b4f8c9a45e2124e46416f`.

Both runs passed 18/18 cells, with no errors or overflow. Go removed its temporary databases; the two run-owned roots were removed after copying logs and independently checked absent.

Command: `CORE_QA_SCALE_RUN_ID=<run> CORE_QA_SCALE_BUDGET=total|per-shard GOMAXPROCS=2 python3 tests/run.py e2e --package ./infrastructure/db/repositories --run ^TestSQLiteShardScale$ --verbose`.
