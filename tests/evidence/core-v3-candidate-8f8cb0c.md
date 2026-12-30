# Core v3 candidate verification

## Runtime revision `8f8cb0c`

The following GitHub-hosted runs used the runtime at `8f8cb0c`. They do not
establish physical failure-domain independence or dedicated-host maximum capacity.
The subsequent composite-source change is opt-in and was not in these runs.

| Check | Result | Evidence |
| --- | --- | --- |
| Go, race and lint | Pass | [Go](https://github.com/Zubrium/core/actions/runs/52656961788) |
| Server integration | Pass | [Integration](https://github.com/Zubrium/core/actions/runs/52656961823) |
| Atlas dialects | Pass | [Atlas](https://github.com/Zubrium/core/actions/runs/52656961787) |
| OpenSpec | Pass | [OpenSpec](https://github.com/Zubrium/core/actions/runs/52656961778) |
| SQL failover | PostgreSQL and MariaDB pass | [SQL failover](https://github.com/Zubrium/core/actions/runs/52656961908) |
| Offline transfer | Pass | [Transfer](https://github.com/Zubrium/core/actions/runs/52656961822) |
| Real storage smoke | 6/6 | [Storage](https://github.com/Zubrium/core/actions/runs/52656961914) |
| Recovery | 6/6 | [Recovery](https://github.com/Zubrium/core/actions/runs/52660280073) |
| Ephemeral | Pass | [Ephemeral](https://github.com/Zubrium/core/actions/runs/52660265136) |
| Workload smoke | Read-heavy, write-heavy, CDN pass | [Read](https://github.com/Zubrium/core/actions/runs/52660269042), [write](https://github.com/Zubrium/core/actions/runs/52660272963), [CDN](https://github.com/Zubrium/core/actions/runs/52660276579) |
| Peak, 15 minutes | 6/6 | [Peak](https://github.com/Zubrium/core/actions/runs/52657022190) |
| Endurance, 2 hours | 6/6 | [Endurance](https://github.com/Zubrium/core/actions/runs/52657025725) |
| Paired comparison | 5/6 initially, 6/6 including focused repeat | [Comparison](https://github.com/Zubrium/core/actions/runs/52657029198), [repeat](https://github.com/Zubrium/core/actions/runs/52659048278) |
| SQLite/FS peak instrumentation | Pass | [Diagnostic run](https://github.com/Zubrium/core/actions/runs/52657387584) |

The first PostgreSQL/MinIO comparison missed two offered requests on the old
baseline out of 15,000 and failed its strict arrival check. The repeat passed.
The initial failure remains part of the evidence.

| Backend | Peak RPS | Peak p95/p99 ms | Endurance RPS | Endurance p95/p99 ms | Endurance requests | Errors |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| MariaDB/FS | 75 | 26/32 | 59.997 | 26/45 | 431922 | 0 |
| MariaDB/MinIO | 75 | 38/53 | 60.000 | 33/45 | 431924 | 0 |
| PostgreSQL/FS | 249.99 | 9/14 | 199.997 | 17/28 | 1439758 | 0 |
| PostgreSQL/MinIO | 249.98 | 12/20 | 199.996 | 19/33 | 1439766 | 0 |
| SQLite/FS | 25 | 15/16 | 20 | 15/17 | 143980 | 0 |
| SQLite/MinIO | 50 | 14/16 | 40 | 9/9 | 287975 | 0 |

All six endurance cases reported zero runtime errors. Cleanup completed for
all recorded objects. Rates are observed lower bounds on shared runners.
Median paired p95/p99 ratios, new divided by v2.0.1, were 0.807/0.799
(MariaDB/FS), 0.864/0.909 (MariaDB/MinIO), 0.860/0.893 (PostgreSQL/FS),
1.047/1.036 (PostgreSQL/MinIO), 0.814/0.838 (SQLite/FS) and 0.646/0.326
(SQLite/MinIO). None exceeds the 5% regression tolerance.

## Local checks and subsequent composite source

| Input | Expected | Result |
| --- | --- | --- |
| Complete routing windows and physical fixture | Verified snapshot with observed requests and elapsed time | Pass, unit and disposable SQLite runtime |
| Missing source, duplicate runtime, missing evidence, partial shard, wrong generation, unattributed call | Reject snapshot | 6/6 cases pass |
| Cancelled context | Return cancellation | Pass |
| `go test ./...`, `go vet ./...`, `go build ./...` | Exit 0 | All pass |
| `python3 tests/run.py lint` | Exit 0 | Pass |
| `GOFLAGS=-race python3 tests/run.py unit` | Exit 0 | Pass |
| `python3 tests/run.py e2e` | Exit 0 | Pass locally; external-service and opt-in cases can skip |
| `npx --yes @fission-ai/openspec@2.5.0 validate --all --strict --no-interactive` | 12/12 | 12/12 pass |

The composite SQLite test uses real SQL routing and a synthetic physical
fixture. It does not validate physical attribution, shared-resource accounting,
or the eight deployment acceptance scenarios in the balancing specification.
No RC is accepted on this evidence alone.

Extended local SQLite scaling passed 18/18 combinations on an Apple M4 with
10 logical CPUs. The operation benchmarks used `-benchtime=100x -cpu=1,4
-count=3 -benchmem`. These short runs do not establish maximum capacity.

## Routing observer workload on `ccc4471`

The opt-in test used four concurrent readers and disposable SQLite/FS. Each
round ran for three seconds, alternating observer order. All 12 runs reported
zero errors and histogram overflow. Values are medians of three rounds.

| Run | Observer | RPS | p95 upper µs | p99 upper µs | CPU seconds | Heap bytes |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Initial | Off | 11782.15 | 445 | 587 | 6.914 | 4155784 |
| Initial | On | 11769.68 | 443 | 588 | 6.911 | 4771864 |
| Repeat | Off | 11832.14 | 439 | 579 | 6.901 | 4281216 |
| Repeat | On | 11839.03 | 436 | 578 | 6.904 | 4058504 |

The initial third enabled round fell to 10182.89 RPS with p95/p99 720/1058 µs.
The repeat did not reproduce that outlier. The short test does not establish
physical attribution or sustained production capacity. Temporary test roots
were removed after each run.

Command `CORE_ROUTING_LOAD_CONFIRM=disposable python3 tests/run.py e2e
--run '^TestRoutingObservationLoad$' --verbose`, repeated twice with separate
temporary directories.

## SQLite scaling on `ccc4471`

`CORE_SQLITE_SCALE_EXTENDED=1 python3 tests/run.py e2e --run
'^TestSQLiteShardScaling$' --verbose` passed 18/18 combinations. Each row
contains 4096 successful read-modify-write cycles, with CAS retries included.
Rates below are cycles per second on the local Apple M4, not HTTP RPS.

| Files | Uniform | Hot group | Hot key | Hot-key conflicts |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 2904.6 | 2919.0 | 630.5 | 19360 |
| 2 | 3464.4 | 2905.5 | 634.4 | 19192 |
| 4 | 3491.1 | 2897.1 | 636.4 | 19235 |
| 8 | 3459.9 | 2897.9 | 636.1 | 19331 |
| 16 | 3393.9 | 2907.1 | 638.8 | 19104 |
| 32 | 3361.5 | 2910.6 | 633.1 | 19222 |

The test verified final values for every key. Its disposable root was removed.
