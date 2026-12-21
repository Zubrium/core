# ModuleData storage comparison

## Environment and method

| Item | Value |
| --- | --- |
| Host | Apple Mac16,12, 10 logical CPUs, 16 GiB RAM |
| OS / Go | macOS 27.2.1 / Go 1.26.4 arm64 |
| PostgreSQL | 17.5, disposable local loopback cluster |
| SQLite | Core's embedded SQLite, WAL, 8 connections, 2 s busy timeout |
| Scenario | 4 workers, 16 shared keys, alternating Get and CAS Put, 1 h TTL |
| Duration | 5 s per mode and backend |
| Latency | Every 64th iteration per worker, Get and Put combined |
| Instrumentation | Go mutex and block profiles at rate 1, PostgreSQL lock sampling every 5 ms |

The benchmark uses a fresh SQLite file and a dedicated PostgreSQL database.
Initialization and the separate forced-lock probe are excluded. Operations
include expected CAS conflicts. SQL counts include attempted record reads,
sequence allocations and record writes, including rolled-back attempts.
Transaction control, initialization and observer queries are excluded.

## Results

| Backend | Mode | Ops/s | p50 ms | p95 ms | p99 ms | CPU s | Peak Go heap MiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| SQLite | persistent | 6,438 | 0.897 | 1.214 | 1.384 | 8.793 | 3.19 |
| SQLite | ephemeral | 752,117 | 0.00171 | 0.0240 | 0.0833 | 10.579 | 16.91 |
| PostgreSQL | persistent | 29,560 | 0.1206 | 0.3046 | 0.3949 | 7.968 | 3.96 |
| PostgreSQL | ephemeral | 755,088 | 0.00175 | 0.0245 | 0.0811 | 11.249 | 5.62 |

| Backend | Mode | Operations | SQL reads | SQL writes incl. sequence | CAS conflicts | Errors |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| SQLite | persistent | 32,194 | 16,097 | 32,194 | 4,024 | 0 |
| SQLite | ephemeral | 3,760,592 | 0 | 0 | 136,142 | 0 |
| PostgreSQL | persistent | 147,808 | 73,904 | 147,808 | 41,681 | 0 |
| PostgreSQL | ephemeral | 3,775,450 | 0 | 0 | 140,239 | 0 |

| Mode | SQLite writer queue wait ms | PostgreSQL sampled lock backend-ms | Go store mutex wait ms |
| --- | ---: | ---: | ---: |
| SQLite persistent | 12,461 | — | 0 |
| SQLite ephemeral | 0 | — | 11,253 |
| PostgreSQL persistent | 0 | 1,375 | 0 |
| PostgreSQL ephemeral | 0 | 0 | 11,572 |

Wait totals aggregate across goroutines or sampled PostgreSQL backends and can
exceed elapsed wall time. SQLite queue time comes from Go blocking profiles.
A separate SQLite probe held a writer transaction for 100 ms and observed
102.026 ms for the blocked Put. PostgreSQL lock samples are approximate.
CPU and heap cover the Go test process. PostgreSQL server CPU/RSS and total
process RSS are outside these measurements. Profiling adds overhead.

## Findings

The initial SQLite runs produced 1–2 SQLITE_BUSY errors per five-second
persistent run. SQLite begins transactions with BEGIN IMMEDIATE. Concurrent
local writers could time out while acquiring the database writer lock.
Core now queues local writers using the configured busy timeout. The final
profiled run had zero unexpected errors. A cancellation/timeout regression
test covers the queue.

The memory mode avoids SQL and has higher throughput in this workload. Its
records disappear on restart and cannot coordinate replicas. It is unsuitable
for the CDN's durable records. These measurements do not establish production
capacity.

## Reproduction

Run from the Core root with a disposable PostgreSQL runtime/migration pair,
Atlas binary, and a fresh database named `zubrium_core_qa_benchmark_*`.

```sh
python3 -B tests/run.py unit --run 'EngineData|SQLiteWriterGate'
python3 -B tests/run.py e2e --run ModuleDataModesSQLite
MODULE_DATA_BENCH=1 MODULE_DATA_BENCH_BACKEND=sqlite \
  python3 -B tests/run.py e2e --run ModuleDataPerformanceComparison
MODULE_DATA_BENCH=1 MODULE_DATA_BENCH_BACKEND=postgres \
  python3 -B tests/run.py e2e --run ModuleDataPerformanceComparison
```

For PostgreSQL set `BENCH_RUNTIME_DSN`, `BENCH_MIGRATION_DSN` and
`TEST_ATLAS_BINARY`. Add `-v` to the underlying Go test invocation to print
`MODULE_DATA_RESULT` and `SQLITE_FORCED_WRITER_LOCK`.
