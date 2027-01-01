# Core v3 capacity and failover evidence

Runtime `9b3c3ab6865b`. Subsequent `b467be2` and `e3da65f` change test tooling only.
The development candidate is not an RC. GitHub-hosted runners share infrastructure.
A passing stage establishes a lower bound for that workload and host.

## Core-only storage matrix

| Backend | 8c5cbf2 peak 600/s, p95/p99 ms, errors | 9b3c3ab peak 600/s, p95/p99 ms, errors |
|---|---:|---:|
| SQLite FS | 5/10, 38 | 371/1095, 2064, aborted |
| SQLite MinIO | 6/9, 0 | 66/659, 1258, aborted |
| PostgreSQL FS | 34/71, 437 | 147/378, 208, aborted |
| PostgreSQL MinIO | 10/17, 0 | 10/17, 0 |
| MariaDB FS | 8/13, 0 | 17/43, 0 |
| MariaDB MinIO | 11/18, 0 | 18/45, 0 |

The first run passed 6/6 [SQLite and MariaDB](https://github.com/Zubrium/core/actions/runs/53193896464)
and [PostgreSQL and remaining configurations](https://github.com/Zubrium/core/actions/runs/53194160340).
The second passed 3/6 [peak](https://github.com/Zubrium/core/actions/runs/53195903259).
The failed stages stopped on the 30-second error guard. Error counts therefore
have different denominators. A shared-runner observation alone does not establish
a code regression. A targeted repeat and diagnostic profiles are recorded separately.

| Check | Result |
|---|---|
| Core Go, vet, build, lint, race unit and E2E | PASS on runtime 9b3c3ab |
| [Real storage smoke](https://github.com/Zubrium/core/actions/runs/53195874475) | 6/6 |
| [Two-hour 480/s endurance](https://github.com/Zubrium/core/actions/runs/53196012931) | In progress at time of this record |
| [Instrumented peak](https://github.com/Zubrium/core/actions/runs/53197298672) | 3/3 passed on targeted configurations |
| [Paired v3 comparison](https://github.com/Zubrium/core/actions/runs/53197914551) | 4/6 passed, two inconclusive |

The paired comparison used baseline `8c5cbf2`, identical 12 resource slots,
12 pinned connections and 40 database connections, three alternating 30-second
samples per version. PostgreSQL FS showed p95 133.682 → 146.935 ms and p99
402.828 → 425.770 ms in round one. Round two stopped on a missed schedule
in the new version. SQLite MinIO stopped in the first baseline sample with
3591 missed of 18000 scheduled and 82 errors. Neither is a confirmed
regression or a passing comparison.

The uninstrumented targeted peak repeat passed 3/3
[run](https://github.com/Zubrium/core/actions/runs/53198808036).
An additional paired comparison
[run](https://github.com/Zubrium/core/actions/runs/53199315705) passed
PostgreSQL FS and stopped at an invalid SQLite MinIO baseline. The baseline
sample missed 1366 of 18000 scheduled requests and had 45 errors. The comparison
tool now retains invalid samples from both versions and marks the result
inconclusive. Its nine Python tests pass. No performance regression is
confirmed by this invalid pair.

## Logical shard scaling

The Mac M4 test used GOMAXPROCS=2, 16 workers, 80% reads and 20% CAS,
three 10-second rounds per cell. All files were on one physical external
SSD. The two budgets passed 18/18 cells each, with zero errors and overflow.
Values are medians, latency values are histogram upper bounds.

| Shards | Fixed total RPS | p95/p99 ms | CPU s | Fixed per-shard RPS | p95/p99 ms | CPU s |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 12842.66 | 5.9/7.2 | 14.07 | 12081.08 | 6.1/7.8 | 13.73 |
| 2 | 12146.04 | 8.2/11.4 | 17.46 | 12544.08 | 7.8/10.8 | 17.22 |
| 4 | 12553.47 | 7.9/15.2 | 17.00 | 12128.74 | 7.8/15.6 | 17.47 |
| 8 | 12536.85 | 6.8/18.0 | 17.45 | 13174.40 | 6.4/15.8 | 18.61 |
| 16 | 12603.23 | 6.4/16.9 | 16.86 | 13458.48 | 5.9/16.2 | 18.20 |
| 32 | 13339.08 | 5.9/13.4 | 17.31 | 11814.66 | 6.1/17.3 | 17.58 |

`CORE_QA_SCALE_RUN_ID=<unique-32-hex> CORE_QA_SCALE_BUDGET=total|per-shard GOMAXPROCS=2 python3 tests/run.py e2e --package ./infrastructure/db/repositories --run '^TestSQLiteShardScale$' --verbose`

Log SHA-256 total `0beb7a3a6a9a71e2e60e33007dd5d0f25c67b1039e4e0bfc3a47101eb725258e`
and per-shard `b33144895714b1b8abae2503428fbf8f8a2f6e38274de37a9da30b897a216567`.
This measures logical scaling on a shared device, including shared CPU.

## Controlled recovery

| Scenario | Expected | Actual |
|---|---|---|
| PostgreSQL synchronous remote_apply, two hosts, controlled stop and promotion | 240 acknowledged rows survive, first new write within 20 s | 240/240, 8.329663 s, 460 retries, 216 after promotion |
| PostgreSQL synchronous, separate Mac internal and external filesystems, race detector | 240 acknowledged rows survive | 240/240, 304 retries, 87 after promotion |
| MariaDB asynchronous, two hosts, controlled stop and promotion after observed catch-up | acknowledged row survives, old transaction rejected, new write succeeds | 1/1, stale 0, fresh 1, 7.686344 s |
| Cleanup of run-owned resources | resources and listeners absent | PASS for all three |

The first and third tests used a disposable remote container and local standby.
Controlled stop is the test fence. It does not prove a production fence,
power-loss durability or synchronous MariaDB RPO 0. Different physical devices
on one host do not establish MultiNode. The cross-node tests do not establish
4/8 independent disks or zones. A trusted physical measurement and placement
authority is still required for production automatic balancing and strict
multi-profile claims. MultiZone is deferred.

## Physical file replication under load

On macOS, `diskutil list physical` identified internal disk0 and external
disk4. The test checked distinct filesystem device IDs 16777234 and 16777240.
The run used newly created private directories on each device, 8 workers,
256 objects, 64 deliberate copy deletions and repairs. Every returned object
and each repaired copy was read and verified. Race detection passed.

| Run | Objects/s | p50 ms | p95 ms | p99 ms | Errors | Cleanup |
|---|---:|---:|---:|---:|---:|---|
| 4225c71cbe2e42e18f0d368ac8498ff7 | 47.50 | 148.01 | 312.11 | 359.43 | 0/256 | Both directories absent |

This measures the replica writer, verified reader and repair together,
including per-object cleanup. It does not establish a general HTTP capacity,
independent nodes, a production placement proof, or MultiZone.

```sh
CORE_QA_RUN_ID=<unique-32-hex> CORE_QA_DISK_A=<new-internal-path> CORE_QA_DISK_B=<new-external-path> GOFLAGS=-race python3 tests/run.py e2e --package ./infrastructure/storage --run '^TestPhysicalFilesystemReplica(Smoke|LoadRecovery)$' --verbose
```
