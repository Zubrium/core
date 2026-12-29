# SQLite partition scaling

Runtime b8d758e, Apple M4, Go 1.26.4 darwin/arm64. One local run per cell.
The command uses a new private SQLite and FS root per topology under Go test cleanup.
The system database counts as the first file. No external storage or network is required.

```sh
CORE_SQLITE_SCALE_EXTENDED=1 python3 tests/run.py e2e --verbose --run '^TestSQLiteShardScaling$'
```

Eight concurrent clients, 32 affinity partitions, one matching scope per partition.
Uniform updates 32 independent keys, hot-group updates 32 keys in one scope,
hot-key updates one shared key. Each cycle reads a JSON counter and increments
with revision CAS. Conflicts retry within the timed cycle. Timings exclude startup,
seeding and final validation. All 18 cells verified the expected value of every
key, including untouched keys. Total successful increments 73,728.

| Files | Distribution | Cycles | Cycles/s | p50 µs | p95 µs | p99 µs | CAS conflicts |
|---:|---|---:|---:|---:|---:|---:|---:|
| 1 | uniform | 4096 | 1431.8 | 5520 | 6061 | 6945 | 0 |
| 1 | hot-group | 4096 | 1414.1 | 5435 | 5794 | 7946 | 0 |
| 1 | hot-key | 4096 | 302.9 | 22577 | 59219 | 104726 | 19429 |
| 2 | uniform | 4096 | 1593.3 | 4980 | 5646 | 6003 | 0 |
| 2 | hot-group | 4096 | 1411.4 | 5585 | 6242 | 7222 | 0 |
| 2 | hot-key | 4096 | 293.2 | 23546 | 55251 | 108706 | 19452 |
| 4 | uniform | 4096 | 1545.7 | 5082 | 6090 | 7335 | 0 |
| 4 | hot-group | 4096 | 1349.5 | 5764 | 6558 | 10736 | 0 |
| 4 | hot-key | 4096 | 282.0 | 24110 | 62784 | 116682 | 19201 |
| 8 | uniform | 4096 | 1562.2 | 5080 | 5803 | 6493 | 0 |
| 8 | hot-group | 4096 | 1375.6 | 5792 | 6283 | 6634 | 0 |
| 8 | hot-key | 4096 | 281.7 | 24575 | 55814 | 114094 | 19234 |
| 16 | uniform | 4096 | 1489.3 | 5322 | 6137 | 7261 | 0 |
| 16 | hot-group | 4096 | 1319.9 | 5921 | 6331 | 8546 | 0 |
| 16 | hot-key | 4096 | 277.9 | 24745 | 58768 | 125251 | 19450 |
| 32 | uniform | 4096 | 1459.0 | 5342 | 6379 | 9498 | 0 |
| 32 | hot-group | 4096 | 1276.1 | 6222 | 6785 | 7656 | 0 |
| 32 | hot-key | 4096 | 259.8 | 26141 | 63300 | 136854 | 19264 |

Uniform throughput peaked at two files in this sample. The single hot key
produced more than four CAS retries per completed update at every file count.
Treat this as a short contention measurement. It does not determine sustained
Balanced RPS, server failover capacity or cross-version regression.

The measurements above used the original one-second queue budget (749e16b).
[Linux CI](https://github.com/Zubrium/core/actions/runs/52277377440) rejected requests during saturation. The conservation fixture now allows 10 seconds for admission and SQLite busy waits and records maximum latency. Production settings are unchanged. The earlier numbers do not establish latency under the new budget.

## Extended run on 68939ae

Apple M4, 10 logical CPUs, Go 1.26.4, macOS arm64. The command above
passed all 18 cells and verified 73,728 successful increments. Each cell
used eight clients and 4,096 cycles. The private root
`/tmp/zubrium-core-v3-scale-iyd0r3l_` was removed and its absence verified.
No external database, network listener or existing data was used.

| Files | Distribution | Cycles/s | p50 µs | p95 µs | p99 µs | CAS conflicts |
|---:|---|---:|---:|---:|---:|---:|
| 1 | uniform | 2818.5 | 2839 | 3058 | 3573 | 0 |
| 1 | hot-group | 2838.8 | 2779 | 3019 | 3148 | 0 |
| 1 | hot-key | 634.5 | 11017 | 22277 | 35849 | 19186 |
| 2 | uniform | 3437.4 | 2304 | 2663 | 2955 | 0 |
| 2 | hot-group | 2866.5 | 2741 | 2980 | 3071 | 0 |
| 2 | hot-key | 644.5 | 10974 | 22690 | 40169 | 18939 |
| 4 | uniform | 3410.7 | 2281 | 2733 | 3750 | 0 |
| 4 | hot-group | 2770.6 | 2777 | 3024 | 3178 | 0 |
| 4 | hot-key | 631.3 | 11069 | 21931 | 33926 | 19338 |
| 8 | uniform | 3385.9 | 2281 | 2815 | 4093 | 0 |
| 8 | hot-group | 2813.3 | 2755 | 3022 | 3133 | 0 |
| 8 | hot-key | 631.5 | 11041 | 22333 | 44075 | 19313 |
| 16 | uniform | 3355.0 | 2319 | 2736 | 3887 | 0 |
| 16 | hot-group | 2854.5 | 2738 | 3016 | 3125 | 0 |
| 16 | hot-key | 636.7 | 11022 | 22149 | 36971 | 19246 |
| 32 | uniform | 3390.8 | 2307 | 2660 | 2991 | 0 |
| 32 | hot-group | 2839.3 | 2740 | 3027 | 3167 | 0 |
| 32 | hot-key | 642.6 | 11005 | 22274 | 40224 | 19021 |

This short local closed-loop run does not establish a sustained production
RPS limit. The shared disk and single hot key limit scaling.
