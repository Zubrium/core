# Shared-host 610 RPS exploration

Base runtime `8da64f4`. SQLite/FS, external SSD, shared Apple M4, GOMAXPROCS and JVM active processors 2. Balanced HTTP workload, 24 resource slots. Each run targeted 610 RPS for 60 seconds. The runner stopped early after sustained violations. These are exploratory failures, not 15-minute or physical-shard acceptance.

| Budget / pinned | Shards | Observed RPS | Successful RPS | Seconds | p95 / p99 ms | Errors | Runtime errors |
|---|---:|---:|---:|---:|---:|---:|---:|
| per-shard / 2 | 1 | 593.2 | 582.2 | 30.038 | 109 / 2573 | 332 | 0 |
| per-shard / 2 | 2 | 590.3 | 576.2 | 29.484 | 132 / 2614 | 417 | 0 |
| per-shard / 2 | 4 | 594.2 | 582.6 | 30.008 | 115 / 2534 | 350 | 0 |
| per-shard / 2 | 8 | 589.3 | 578.3 | 30.030 | 84 / 2521 | 331 | 0 |
| total / 16 | 1 | 578.6 | 461.3 | 30.038 | 295 / 981 | 3521 | 0 |
| total / 16 | 4 | 578.9 | 468.4 | 29.538 | 320 / 828 | 3262 | 0 |
| total / 8 | 1 | 578.5 | 556.4 | 30.200 | 271 / 2592 | 668 | 0 |
| total / 8 | 4 | 584.2 | 565.5 | 29.574 | 237 / 2633 | 553 | 0 |
| total / 2 | 1 | 597.0 | 585.7 | 29.691 | 119 / 2585 | 334 | 0 |
| total / 2 | 2 | 600.5 | 590.8 | 29.874 | 75 / 2651 | 289 | 0 |
| total / 2 | 4 | 594.8 | 584.0 | 29.527 | 118 / 2531 | 320 | 0 |
| total / 2 | 8 | 596.2 | 581.2 | 30.035 | 105 / 2725 | 451 | 0 |

All 12 runs failed their normal-phase gates. With 2 pinned connections, errors were concentrated in file writes and uploads. Increasing the pinned budget did not resolve the failures and 16 produced errors across operation classes. Shards shared one physical SSD and CPU. No independent hardware scaling or causal bottleneck is established.

The fixed-total budget used 256 database connections, fixed-per-shard used 32 per file. The pinned experiments used 256 total connections. Logs, JTL and metrics were removed with the isolated run. [Run manifests and hashes](core-v3-shared-610.json).
