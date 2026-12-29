# Core v3 acceptance

## Current release decision

**Open.** Runtime changes after 1c2b3c6 invalidate a blanket release claim.

## Current candidate checks

The following GitHub-hosted checks ran against
`96d2872ee5849ab6ee6b619cd6c78c87b5b44925`.

| Check | Result | Evidence |
|---|---|---|
| Go | PASS | [Go](https://github.com/Zubrium/core/actions/runs/52431214022) |
| Server integration | PASS | [Integration](https://github.com/Zubrium/core/actions/runs/52431213949) |
| Atlas dialects | PASS | [Atlas](https://github.com/Zubrium/core/actions/runs/52431213971) |
| Real storage smoke | 6/6 | [Storage](https://github.com/Zubrium/core/actions/runs/52431213934) |
| Offline transfer | PASS | [Transfer](https://github.com/Zubrium/core/actions/runs/52431213948) |
| Documentation | PASS | [Documentation](https://github.com/Zubrium/core/actions/runs/52431214101) |
| Load smoke | PASS | [Load](https://github.com/Zubrium/core/actions/runs/52431214109) |
| 15-minute peak | 6/6 | [Peak](https://github.com/Zubrium/core/actions/runs/52431254183) |
| Paired v2 comparison | 6/6 | [Comparison](https://github.com/Zubrium/core/actions/runs/52437533080) |
| Two-hour endurance | In progress | [Endurance](https://github.com/Zubrium/core/actions/runs/52434183178) |

The [recovery matrix](https://github.com/Zubrium/core/actions/runs/52444638485)
passed 6/6. [Four workload smoke runs](../tests/evidence/core-v3-workloads.md)
passed. Separate SQLite/FS peak results include a failed CDN latency run
and its passing repeat. These are shared-runner observations.

Local checks also passed `python3 tests/run.py lint`,
`GOFLAGS=-race python3 tests/run.py unit`, `python3 tests/run.py e2e`,
`go test ./...`, `go vet ./...` and `go build ./...`.
The Linux process sampler is tested on Linux CI. It supplies raw counters,
not partition attribution or a complete physical measurement source.
Signed placement verification uses a test authority in automated tests.
Neither establishes physical zone isolation. Release load, comparison and
deployment-specific acceptance remain separate.

The [SQL diagnosis](../tests/evidence/core-v3-sql-diagnostics.md) records
the failed comparisons, CPU profiles and subsequent optimizations.
The [peak measurements](../tests/evidence/core-v3-sql-diagnostics.md#peak-on-96d2872)
are lower bounds on shared runners. They do not establish maximum capacity.
The [b8d758e comparison](../tests/evidence/core-v3-comparison-52275982049.md)
failed on three of six backends. [Peak](https://github.com/Zubrium/core/actions/runs/52275957517)
and [recovery](https://github.com/Zubrium/core/actions/runs/52275970140)
completed on that revision. The two-hour [endurance](https://github.com/Zubrium/core/actions/runs/52275947540)
test passed 5/6. SQLite + MinIO at 40 offered RPS processed 287825 requests,
39.981 RPS, zero request or runtime errors, p50/p95/p99 3/170/384 ms.
Both p95 and p99 exceeded the 100/250 ms limits. A later instrumented
[SQLite/MinIO repeat](../tests/evidence/core-v3-sqlite-minio-52331171159.md)
at the same target failed p99 at 256 ms and reported seven HTTP 503 responses.
Its aggregate storage timings do not establish the cause of those responses.

The [comparison after file lookup changes](https://github.com/Zubrium/core/actions/runs/52279455741)
passed 6/6 on a6f3ddc and excludes subsequent topology changes.
Medians of the final three pairs per backend, milliseconds, baseline v2.0.1.

| Backend | Offered RPS | Rounds | p95 old → new | p99 old → new |
|---|---:|---:|---:|---:|
| MariaDB FS | 75 | 2 | 48.688 → 49.224 | 54.648 → 56.653 |
| MariaDB MinIO | 75 | 1 | 28.515 → 28.232 | 32.449 → 32.481 |
| PostgreSQL FS | 250 | 1 | 21.731 → 22.603 | 23.107 → 23.958 |
| PostgreSQL MinIO | 250 | 2 | 24.942 → 25.998 | 27.458 → 28.525 |
| SQLite FS | 50 | 1 | 13.016 → 12.292 | 14.009 → 13.416 |
| SQLite MinIO | 50 | 1 | 111.961 → 24.030 | 250.234 → 170.805 |

## Four-owner pagination

TestFourOwnerPageContract reproduced two failures on 75072ab. Partial reads
masked an invalid map and accepted a malformed cursor. After the fix the test
passed under `GOFLAGS=-race python3 tests/run.py unit`. With one owner offline,
complete reads returned no data or cursor and diagnostics identified the missing
partition. After changing one owner between pages, 100/100 keys were returned
in order at page size 7. This uses synthetic repositories. Physical migration
and CSV transport need separate evidence. Local E2E, lint, Go test, vet and
build also exited successfully.

TestSQLiteFourShardPaginationAndOutage uses four disposable SQLite shard
files and a fifth SQLite catalog. After the first page, the actual partition
migration worker copied and switched partition 2 from `three` to `two`.
The remaining pages contained all 100 seeded keys in order, without duplicates.
Closing the `four` pool left an independent read available, complete listing
returned no partial page or cursor, and diagnostic listing identified exactly
partition 3 as missing. Both normal and race-enabled targeted E2E passed.
`tests/run.py lint` passed. The test temporary directory was removed. CSV and
remote PostgreSQL/MariaDB cases remain separate acceptance work.

## Earlier evidence for 1c2b3c6

| Gate | Result | Evidence |
|---|---|---|
| Go unit, lint, E2E, build | PASS | [Go](https://github.com/Zubrium/core/actions/runs/52267534741) |
| Atlas dialects | PASS | [Atlas](https://github.com/Zubrium/core/actions/runs/52267534898) |
| PostgreSQL integration | PASS | [Integration](https://github.com/Zubrium/core/actions/runs/52267534739) |
| Six storage combinations | 6/6 | [Real storage](https://github.com/Zubrium/core/actions/runs/52267534765) |
| Recovery matrix | 6/6 | [Recovery](https://github.com/Zubrium/core/actions/runs/52253958486) |
| PostgreSQL fenced promotion | 1/1 | [Failover](../tests/evidence/core-v3-fenced-failover.md) |
| Offline transfers | PASS | [Offline transfer](https://github.com/Zubrium/core/actions/runs/52267535169) |
| v2/v3 paired comparison | 6/6 | [Comparison](../tests/evidence/core-v3-comparison-52234734153.md) |
| 15-minute peak and 2-hour endurance | 6/6 each | [Load](../tests/evidence/core-v3-release-load.md) |
| Four workload smoke profiles | 4/4 | [Workloads](../tests/evidence/core-v3-workloads.md) |

Local checks included `go test ./...`, `go vet ./...`, `go build ./...`,
`GOFLAGS=-race python3 tests/run.py unit`, and the repository E2E runner.
The paired comparison uses three pairs per round and repeats a regression
above 5%. See the load evidence for passing targets and prior failed runs.

Production placement proofs require a trusted infrastructure adapter.
The fenced PostgreSQL test uses a controlled local fence. Independent
physical zones and dedicated-host maximum capacity have not been verified.
Shared-runner RPS are lower bounds. These deployment-specific guarantees
must be validated by the operator on the target infrastructure.

## Local topology checks

The original directory failed TestDirectoryIndependentProgress after 1 second.
The updated directory completed the independent read and store removal during
a stalled catalog load and rejected the obsolete result. TestPlacementGenerationRefreshAndContradiction
checks refresh, repeat read and inconsistent ownership. TestCounterRejectsGenerationChange
checks both stable reads and paused stripes, including release on conflict.

All three tests passed under `GOFLAGS=-race python3 tests/run.py unit`.
`python3 tests/run.py e2e`, `python3 tests/run.py lint`, `go test ./...`,
`go vet ./...` and `go build ./...` exited successfully locally.
External storage and multi-zone checks are outside this result.

## Cross-dialect migration coverage

The Atlas CI workflow provisions five explicitly named disposable PostgreSQL
databases and five MariaDB databases on its ephemeral service containers. It
applies the checked-in Atlas histories and uses a restricted runtime principal
to run both the three-database migration workflow and the four-shard
pagination, migration and outage scenario with the race detector.
[CI run 52333762456](https://github.com/Zubrium/core/actions/runs/52333762456)
on 43c578e passed 4/4 server scenarios. The job reports successful service
container shutdown. No host volumes or external database were used. The first
run failed during provisioning because the Atlas user lacked MariaDB database
permissions; that grant was corrected before this run. Local server cases were
skipped because disposable services were not configured on the host.

## Open implementation and verification work

- PostgreSQL/FS load smoke `fd0ef86` reported a fatal instance heartbeat before fault injection; root cause remains open. See [diagnostic evidence](../tests/evidence/core-v3-load-fd0ef86-heartbeat.md).
- The [integration run](https://github.com/Zubrium/core/actions/runs/52413237811) passed the explicit PostgreSQL heartbeat contention test under `-race`. A short row lock recovered and a prolonged lock caused the instance to fail closed. This controlled experiment does not establish the cause of the earlier failure.
- Automatic workflow admission now checks the observed shard set under the same database lock as registry changes. `GOFLAGS=-race python3 tests/run.py e2e --run '^TestSQLiteBalanceInventorySerializesRegistryChanges$' --verbose` passed on a disposable SQLite database. This covers admission, not physical resource attribution or a lock held throughout migration.
- [Atlas CI](https://github.com/Zubrium/core/actions/runs/52414352016) passed the PostgreSQL and MariaDB catalog lock scenarios on `27aa810`. The [integration](https://github.com/Zubrium/core/actions/runs/52414879325) and [load matrix](https://github.com/Zubrium/core/actions/runs/52414879293) passed on `3f653a6`.
- `GOFLAGS=-race python3 tests/run.py e2e --verbose --run '^TestSQLiteRuntimeRecordsRoutingAttempts$'` passed with a disposable runtime. It observed two keyed calls and one list without partition attribution. Physical measurements and cross-process aggregation remain unverified.
- The 40 RPS SQLite/MinIO two-hour repeat passed on `72f12e5`; the earlier p99 failure and current-head acceptance remain open. See [repeat evidence](../tests/evidence/core-v3-sqlite-minio-52388377888.md).

- Bounded per-key admission has local race-tested queue coverage; load and
  multi-process fairness acceptance remain open (local queues are not shared).
- A regression test reproduced migration admission with an omitted partition.
  The controller now checks complete, unique partition coverage against the
  catalog. Targeted controller unit tests and the three SQLite replan scenarios
  passed under the race detector.
- [Local paired SQLite routing-observer load](../tests/evidence/core-v3-routing-observation-load.md) completed 6/6 short runs with zero errors. This is not the full physical collector or a release performance gate.
- Automatic balancing still requires a trusted measurement provider. The
  SQLite tests use controlled inputs and do not establish production
  collection of all eight metrics or multi-node operation.
- Dedicated-host capacity and independent physical failure-zone tests have not
  been completed. Shared GitHub runners do not establish those guarantees.
- Placement validation now rejects contradictory node/zone and disk evidence.
  The signed verifier passed race tests for challenge replay, invalid
  signatures, generation rollback, expiry, resource limits and concurrency.
  These tests use a test signer and do not establish physical independence.
- CDN v3 integration and its browser and product scenarios remain open.
