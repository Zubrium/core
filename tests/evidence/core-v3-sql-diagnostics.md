# SQL overhead diagnosis

The [paired comparison](https://github.com/Zubrium/core/actions/runs/52422279144)
on 9e7ea97 against v2.0.1 passed 4/6 backends. Both failed backends
exceeded the 5% threshold after a second three-pair round. These are
GitHub-hosted Linux runners with four reported logical CPUs, not dedicated
capacity measurements.

| Backend | Offered RPS | Round | Old p95 ms | New p95 ms | Old p99 ms | New p99 ms |
|---|---:|---:|---:|---:|---:|---:|
| PostgreSQL FS | 250 | 1 | 14.415 | 15.254 | 15.635 | 16.494 |
| PostgreSQL FS | 250 | 2 | 14.342 | 15.077 | 15.631 | 16.309 |
| MariaDB FS | 75 | 1 | 42.683 | 46.321 | 183.255 | 163.218 |
| MariaDB FS | 75 | 2 | 40.437 | 46.951 | 109.253 | 153.363 |

The [paired CPU profiles](https://github.com/Zubrium/core/actions/runs/52426328714)
on 181bb85 use one 60-second run per version. MariaDB v3 spent 6.81 of
42.87 sampled CPU seconds in regexp compilation and 22.51 seconds
in SQL rewriting cumulatively. v2 also compiled expressions on the hot path.
958355a moves the MariaDB expressions to package initialization. This
removes repeated compilation without changing SQL transformations.

PostgreSQL profiles show substantial syscall time and additional guarded
queries. 4bd37cf removes uppercase copies and field splitting for ASCII
read classification, retaining the original Unicode path. A local Apple
M4 microbenchmark on one representative query, three runs, measured
473–481 ns/op and zero allocations for the ASCII path versus 1230–1241
ns/op, 672 B/op and two allocations for the reference. This microbenchmark
does not establish the end-to-end regression gate.

The full comparison and release load results for the changed runtime must
be evaluated independently. Profiles contain no SQL parameters or tokens.

The [first PostgreSQL FS peak attempt](https://github.com/Zubrium/core/actions/runs/52427557757)
on 4bd37cf aborted after 30 seconds. At 250 offered RPS it recorded
6,657 samples, 66 HTTP 503 responses, 221.57 RPS, p95 76 ms and p99
1,001 ms. The harness reported resource queue refusals. Admission telemetry
recorded 14 interactive rejections and 145 acquisitions above 100 ms.
This identifies admission pressure, but does not prove that the configured
three slots were the only cause. A separate 8-slot, 16-connection run
tests that hypothesis. The failed run is not a pass.

The [4bd37cf comparison](https://github.com/Zubrium/core/actions/runs/52427553926)
passed 3/6. Confirmed p95 regressions included SQLite FS 17.754 → 21.948 ms,
SQLite MinIO 18.857 → 21.506 ms and PostgreSQL FS 21.335 → 22.507 ms
in the second round. The SQLite dialect also compiled expressions per query.
96d2872 compiles them once, skips irrelevant expressions for ASCII statements
and avoids copying unquoted SQL. On Apple M4, three local runs of
`BenchmarkSQLiteRewriteSQL` measured 131.6–133.6 µs/op, 72.1 KB/op
and 534 allocations before the change, versus 60.3 µs/op, 8.1 KB/op
and 48 allocations after it. This is a microbenchmark, not a release pass.

## Peak on 96d2872

The [15-minute peak](https://github.com/Zubrium/core/actions/runs/52431254183)
passed 6/6. All stages recorded zero request and runtime errors and no SLO
violations. These are shared GitHub-hosted runners, not dedicated hardware.
The PostgreSQL runs used eight resource slots and 16 connections. The other
runs used three slots and 12 connections.

| Backend | Target RPS | Actual RPS | Samples | p95 ms | p99 ms |
|---|---:|---:|---:|---:|---:|
| PostgreSQL FS | 250 | 249.964 | 224701 | 17 | 26 |
| PostgreSQL MinIO | 250 | 249.984 | 224787 | 11 | 19 |
| MariaDB FS | 75 | 74.998 | 67437 | 26 | 33 |
| MariaDB MinIO | 75 | 74.997 | 67416 | 40 | 54 |
| SQLite FS | 25 | 25.004 | 22478 | 15 | 16 |
| SQLite MinIO | 50 | 50.001 | 44951 | 14 | 15 |

The artifact for each backend includes a cleanup record. Different offered
rates and resource settings prevent treating these figures as a controlled
cross-backend capacity comparison. Paired regression and two-hour endurance
are separate gates.

## Paired comparison on 1577215

The [six-backend comparison](https://github.com/Zubrium/core/actions/runs/52437533080)
passed 6/6 against v2.0.1. The runtime is identical to 96d2872. The
intervening commits change only diagnostics and documentation. Each median
covers three 60-second samples, with equal offered load and the same workload
harness for both revisions. All 36 samples recorded zero errors. Shared
GitHub runners do not establish dedicated-host capacity.

| Backend | Offered RPS | Old p95 ms | New p95 ms | Old p99 ms | New p99 ms |
|---|---:|---:|---:|---:|---:|
| PostgreSQL FS | 250 | 15.568 | 15.718 | 39.093 | 40.172 |
| PostgreSQL MinIO | 250 | 13.286 | 13.268 | 14.101 | 14.508 |
| MariaDB FS | 75 | 25.374 | 19.621 | 29.553 | 22.689 |
| MariaDB MinIO | 75 | 28.558 | 23.283 | 32.361 | 25.792 |
| SQLite FS | 25 | 13.441 | 9.109 | 14.494 | 10.221 |
| SQLite MinIO | 50 | 16.223 | 11.766 | 17.498 | 12.701 |

The earlier [96d2872 comparison](https://github.com/Zubrium/core/actions/runs/52434179781)
failed on SQLite FS after five overload responses in one sample. That
sample did not include admission diagnostics, so its root cause remains
unproven. A [targeted repeat](https://github.com/Zubrium/core/actions/runs/52436152544)
and the full comparison passed. The new report includes resource admission
counters collected after the measured interval. These counters include
fixture warmup. A successful repeat does not erase the prior failure.

## Two-hour endurance on 96d2872

The [endurance matrix](https://github.com/Zubrium/core/actions/runs/52434183178)
passed 6/6 at 80% of the peak targets. All stages recorded zero request and
runtime errors, no SLO violations, and a cleanup record. The actual elapsed
load interval was approximately 7,199 seconds per backend.

| Backend | Target RPS | Actual RPS | Samples | p95 ms | p99 ms |
|---|---:|---:|---:|---:|---:|
| PostgreSQL FS | 200 | 199.999 | 1439840 | 9 | 16 |
| PostgreSQL MinIO | 200 | 199.995 | 1439799 | 10 | 20 |
| MariaDB FS | 60 | 60.000 | 431945 | 28 | 34 |
| MariaDB MinIO | 60 | 59.995 | 431922 | 25 | 31 |
| SQLite FS | 20 | 20.000 | 143988 | 9 | 10 |
| SQLite MinIO | 40 | 40.000 | 287964 | 15 | 17 |

The runtime was unchanged by later documentation and comparison-report
commits. This shared-runner result establishes the tested offered rates,
not a maximum on dedicated hardware or physical failure-zone isolation.
