# Core v3 acceptance

## Current release decision

[Latest runtime and physical recovery evidence](../tests/evidence/core-v3-capacity-failover-9b3c3ab.md) records the current candidate, the failed peak stages and the remaining physical gates. No RC has been issued.

**Open.** Core RC and CDN release acceptance remain gated. Complete
MultiDisk/MultiNode placement, trusted physical balancing measurements and
dedicated capacity remain unverified. MultiZone is deferred.

[Confirmed local Balanced load](../tests/evidence/core-v3-confirmed-load.md)
passed 325 RPS for 15 minutes and 260 RPS for two hours on a shared
SQLite/FS host. [The 610 RPS exploration](../tests/evidence/core-v3-shared-610.md)
failed all 12 configurations. These runs do not establish dedicated
physical capacity. The proposed 600/480 RPS targets remain unverified.

[Controlled cross-node PostgreSQL recovery](../tests/evidence/core-v3-postgres-cross-node.md)
verified 240 acknowledged writes and 6.357375 s to the first write after
fencing. This is a test-controller fence, not production placement proof.
[Controlled cross-node MariaDB recovery](../tests/evidence/core-v3-mariadb-cross-node.md)
verified the replayed row and rejected a stale transaction in 7.459027 s.
Its asynchronous replication does not establish synchronous durability.
[The paired local comparison](../tests/evidence/core-v3-paired-comparison-local.md)
failed the p99 regression gate in both rounds. [SQLite shard budget
experiments](../tests/evidence/core-v3-shard-budget.md) used one physical
device and cannot establish physical scaling.

Recent local checks also include [two-filesystem PostgreSQL recovery](../tests/evidence/core-v3-postgres-two-filesystems.md),
[SQLite startup rollback](../tests/evidence/core-v3-shard-startup-rollback.md),
[PostgreSQL startup rollback](../tests/evidence/core-v3-postgres-startup-rollback.md)
and [MariaDB startup rollback](../tests/evidence/core-v3-mariadb-startup-rollback.md).

## Earlier quota checks

Runtime `71fc528`, followed by test-only correction `c371bbc`.
[Distributed quota evidence](../tests/evidence/core-v3-quota-acceptance.md)
records the commands, server tests and release load results. Physical
placement and dedicated capacity remain open. No Core RC has been issued.

## Earlier candidate checks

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
| Two-hour endurance | 6/6 | [Endurance](https://github.com/Zubrium/core/actions/runs/52434183178) |

The [recovery matrix](https://github.com/Zubrium/core/actions/runs/52444638485)
passed 6/6. [Four workload smoke runs](../tests/evidence/core-v3-workloads.md)
passed. Separate SQLite/FS peak results include a failed CDN latency run
and its passing repeat. These are shared-runner observations.

Local checks also passed `python3 tests/run.py lint`,
`GOFLAGS=-race python3 tests/run.py unit`, `python3 tests/run.py e2e`,
`go test ./...`, `go vet ./...` and `go build ./...`.
The Linux process sampler is tested on Linux CI. It supplies raw counters,
not partition attribution or a complete physical measurement source.
[SQL write guard](../tests/evidence/core-v3-sql-write-guard.md) covers the
restricted read classifier and the SQLite multi-statement regression.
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

## Distributed event quotas

The current runtime replaces fixed byte allocations with a durable central
reserve and recoverable partition grants and returns. The previous load
results above predate this change. Local checks passed `go test ./...`,
`go vet ./...`, `go build ./...`, `python3 tests/run.py lint`,
`GOFLAGS=-race python3 tests/run.py unit` and
`GOFLAGS=-race python3 tests/run.py e2e` on the implementation before
the final maintenance scheduling adjustment. The affected event E2E cases
were rerun with the race detector after that adjustment.

The targeted SQLite suite covers three lost acknowledgement points in both
directions, concurrent allocation, conservation, catalog outage, delayed
reclaim and invalid configuration. PostgreSQL and MariaDB run the shared
lost acknowledgement scenarios in the Atlas CI job. Server results and
release load evidence are recorded in the linked quota acceptance report.

## Open release gates

- **Directory refresh.** [Independent namespace refresh](../tests/evidence/core-v3-isolated-directory-refresh.md)
  preserves failed snapshots while refreshing healthy namespaces.
- **Shard reconciliation.** [Independent reconciliation](../tests/evidence/core-v3-isolated-shard-sync.md)
  now continues after individual shard failures. [SQLite startup rollback](../tests/evidence/core-v3-shard-startup-rollback.md)
  verifies acquired lock release and corrected restart. [PostgreSQL rollback](../tests/evidence/core-v3-postgres-startup-rollback.md)
  verifies connection release. [MariaDB rollback](../tests/evidence/core-v3-mariadb-startup-rollback.md)
  passed twice with separate scoped runtime identities.
- **Server settings.** [New-connection durability checks](../tests/evidence/core-v3-server-durability.md)
  reject unsafe PostgreSQL and MariaDB settings. This does not establish
  ongoing configuration safety or independent replicas.
- **Physical resilience.** No fully accepted MultiDisk/MultiNode deployment or
  trusted infrastructure authority was available for acceptance. Physical
  MultiZone acceptance is explicitly deferred. The signed
  verifier tests use a test signer. The PostgreSQL cross-node failover uses a
  controlled fence and does not prove production placement.
  [MariaDB cross-node recovery](../tests/evidence/core-v3-mariadb-cross-node.md)
  covers controlled promotion after catch-up, without synchronous durability. A [two-filesystem smoke](../tests/evidence/core-v3-two-filesystems-smoke.md)
  verified object failover and repair on an external SSD without a disk outage.
  A [cross-node smoke](../tests/evidence/core-v3-cross-node-smoke.md) also
  verified FS/MinIO object recovery over SSH. See
  [native two-filesystem PostgreSQL recovery](../tests/evidence/core-v3-postgres-two-filesystems.md)
  preserved 240 acknowledged writes after a controlled primary stop. See
  [placement requirements](CORE-V3-PLACEMENT-PROOFS.md) and
  [controlled failover](../tests/evidence/core-v3-fenced-failover.md).
- **Physical balancing measurements.** Routing observations, the Linux
  process and cgroup samplers, mTLS transport and evidence validation are tested.
  A trusted source of all eight metrics, physical resource identities and
  verified partition attribution across every runtime is still required.
  The source must pass the eight scenarios in
  [the measurement contract](../openspec/specs/core-v3-balancing-measurements/spec.md).
  Signed placement and measured-evidence transport checks are recorded in
  [local transport evidence](../tests/evidence/core-v3-authority-transport.md).
  The [cgroup smoke](../tests/evidence/core-v3-cgroup-sampling.md) covers raw
  counters only.
  [Scoped list attribution](../tests/evidence/core-v3-list-attribution.md)
  covers unique-owner partition observations and the SQLite runtime.
- **Dedicated capacity.** Shared GitHub runners passed the recorded offered
  rates and do not establish maximum capacity or independent failure zones.
  [Local calibration](../tests/evidence/core-v3-calibration.md) brackets all four
  workloads on SQLite/FS on a shared host.
  The reproducible dedicated-host tests remain open. The local paired
  p99 comparison failed twice, and the 600/480 RPS targets remain open.
- **CDN.** Stage 7 is gated on an independently accepted immutable Core RC.
  CDN `dev_v2` has not been migrated or accepted against this candidate.
  Admin, product E2E and stable release remain open.
  A [read-only API preflight](../tests/evidence/core-v3-cdn-api-preflight.md)
  identifies integration areas. It does not replace RC compilation or acceptance.

## Required infrastructure for the remaining gates

Provide an isolated, disposable deployment with independently verified disks
and nodes, PostgreSQL and MariaDB primary/replica pairs with an externally
enforced write fence, independent file copies, and credentials scoped to the
test resources. The trusted authority must sign fresh placement challenges
and verify actual placement and synchronous durability. Configure a trusted
measurement source and complete runtime inventory. Provide SSH or a
self-hosted CI runner with access to that deployment and permission to
interrupt only the disposable resources. Record the inventory, resource
identities, failure injections, recovery times and cleanup evidence.

Independent zones are required for the separately deferred MultiZone acceptance.

A repository runner inventory returned zero self-hosted runners. The
configured office SSH alias rejected authentication in a read-only probe.
No existing deployment or data was modified. Do not publish an RC until the
mandatory Core gates are accepted.

[Two-device shard comparison](../tests/evidence/core-v3-physical-shard-scale-726b5ea.md) records physical placement and limits.
