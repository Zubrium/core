# Core v3 capacity and recovery — runtime 726b5ea

Runtime `726b5eadee0c79dcad7ffa0971e5da19c575f653` fixes local
child-task wakeup after commit. Follow-up `1922e2f` changes tests and evidence
only. The runtime has not been published as an RC.

## Checks

| Check | Result | Evidence |
|---|---|---|
| Go test, vet, build, lint | PASS | Local checkout |
| Unit and E2E, including race | PASS, 407 unit / 174 E2E entries discovered | Local checkout, external cases require separate services |
| OpenSpec strict | 14/14 | Local checkout |
| Six real storage smoke combinations | 6/6 | [CI](https://github.com/Zubrium/core/actions/runs/53203557297) |
| Two-device SQLite shard comparison | 18/18 | [Evidence](core-v3-physical-shard-scale-726b5ea.md) |
| Two-filesystem PostgreSQL, race | 240/240 acknowledged rows verified | Controlled stop, 304 retries, 87 acknowledgements after promotion, cleanup PASS |
| Two-node PostgreSQL | 240/240 acknowledged rows verified | Controlled fence, 8.329663 s to first confirmed write |
| Two-node MariaDB, race | 1/1 acknowledged, stale write rejected | Controlled stop after asynchronous catch-up, 7.686344 s, cleanup PASS |
| Physical file replica recovery, race | 256/256 verified, 64 repaired | Two filesystem devices, 8 workers, 47.50 objects/s, p95 312.11 ms, p99 359.43 ms |

Controlled stops and the test controller do not establish production fencing,
independent zones or zero data loss for arbitrary failures. MariaDB replication
in this test was asynchronous. The two-device tests share one host and CPU.

## Balanced peak on shared GitHub runners

[600/s, 900 s](https://github.com/Zubrium/core/actions/runs/53203561021)
passed 3/6. Failed stages stopped early on the error guard. Values below are
successful RPS and measured percentiles in the observed stage, including
aborted stages. They do not establish a hardware maximum.

| Backend | Successful RPS | Errors / samples | p95 ms | p99 ms | Result |
|---|---:|---:|---:|---:|---|
| SQLite FS | 550.396 | 1185 / 17245 | 128 | 857 | FAIL |
| SQLite MinIO | 559.805 | 1082 / 17636 | 41 | 919 | FAIL |
| PostgreSQL FS | 599.956 | 40 / 540000 | 13 | 25 | PASS |
| PostgreSQL MinIO | 600.000 | 0 / 540000 | 11 | 21 | PASS |
| MariaDB FS | 451.712 | 3118 / 16612 | 888 | 2297 | FAIL |
| MariaDB MinIO | 600.000 | 0 / 540000 | 12 | 21 | PASS |

A [targeted repeat](https://github.com/Zubrium/core/actions/runs/53204513102)
and [instrumented repeat](https://github.com/Zubrium/core/actions/runs/53204516253)
also observed early failures. Harness logs identify bounded SQL admission
queue exhaustion. CPU profiles include SQLite statement preparation and
execution. Host interference and the contribution of application contention
have not been independently separated.

[Earlier runtime 8c5cbf2 peak](https://github.com/Zubrium/core/actions/runs/53193896464)
[and remaining combinations](https://github.com/Zubrium/core/actions/runs/53194160340)
passed 6/6. This is a different runtime revision and does not override the
failed stages above.

## Paired and endurance results

[Paired 600/s, 3 slots](https://github.com/Zubrium/core/actions/runs/53203977522)
plus [SQLite MinIO](https://github.com/Zubrium/core/actions/runs/53203981145)
produced 3/6 passes and 3/6 inconclusive comparisons. Both versions saturated
in the inconclusive cases. No confirmed regression can be inferred from
invalid samples. [480/s endurance](https://github.com/Zubrium/core/actions/runs/53203564300)
remains open at this checkpoint, with SQLite MinIO already failed.
Additional resource-budget and lower-rate paired runs are recorded in the
current acceptance report when complete.

## Boundaries

A complete trusted physical measurement source, provider-enforced fencing,
four/eight independently verified devices and deployment-specific MultiNode
acceptance remain open. MultiZone is deferred. MinIO is S3-compatible, not AWS
S3. No stable release or RC is approved by these results alone.
