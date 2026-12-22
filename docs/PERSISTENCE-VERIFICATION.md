# Persistence verification

## RC6 published-module matrix

The [disposable CDN run](https://github.com/Zubrium/cdn/actions/runs/50946742839)
copied the pinned `v1.4.0-rc.6` Go module to a private run directory and
executed `GOFLAGS="-race -mod=readonly -v" python3 tests/run.py e2e --run
'^TestDisposableBackendRuntimeMatrix$'` with real PostgreSQL, MariaDB,
SQLite, private FS and MinIO. All six subtests passed. The same run passed
the six native CDN combinations and verified cleanup. AWS S3 was not tested.

The transfer, interruption, failure and synthetic Atlas results below were
recorded before RC6. The RC6 PostgreSQL write change also passed the
[dedicated PostgreSQL race test](https://github.com/Zubrium/core/actions/runs/50941045812).

## RC6 individual PostgreSQL operations

The same instrumented comparison was repeated for individual operations on
hosted runners. Each row is one 30-second sample with two workers, comparing
v1.3.1 with the RC6 implementation. All six samples reported zero errors.

| Operation | Baseline RPS | RC6 RPS | Change | CPU seconds baseline → RC6 | p99 ms baseline → RC6 |
| --- | ---: | ---: | ---: | ---: | ---: |
| [Module read](https://github.com/Zubrium/core/actions/runs/50947672693) | 9,978.9 | 8,981.7 | -10.0% | 18.01 → 22.63 | 0.325 → 0.384 |
| [File read](https://github.com/Zubrium/core/actions/runs/50947677542) | 3,543.0 | 3,174.7 | -10.4% | 18.83 → 22.57 | 0.999 → 1.207 |
| [Session](https://github.com/Zubrium/core/actions/runs/50947685437) | 635.6 | 697.0 | +9.7% | 9.63 → 17.31 | 20.027 → 3.885 |

Module and file reads show higher process CPU time per request in these
samples. No PostgreSQL lock waits were sampled. A single sample per operation
cannot establish the cause of the mixed-workload regression or a sustained
capacity limit. Raw data is available for [module reads](../tests/evidence/persistence-profile-rc6-module-read.jsonl),
[file reads](../tests/evidence/persistence-profile-rc6-file-read.jsonl) and
[sessions](../tests/evidence/persistence-profile-rc6-session.jsonl).

## PostgreSQL connection outage

The [integration run](https://github.com/Zubrium/core/actions/runs/50922680990)
passed the dedicated PostgreSQL outage scenario and its race-detector repeat,
each against a separate fresh database. A loopback proxy closed the test's
existing connections and refused new ones. Persistent-session authentication
and upload failed during the outage. After reconnect, the session recovered,
the upload succeeded, replay returned the same file ID, and the bytes matched.
This verifies connection loss and recovery for Core clients. It does not
exercise a PostgreSQL server restart or MariaDB outage.

## Release candidate 3 verification

The six-backend race matrix now covers interrupted streaming and staging publication,
restart of a leased task with fencing, and an injected unavailable database at file
commit. All 18 additional cases passed. The database fault is injected at the
transaction boundary while the underlying database remains available.

A test-only second Atlas revision passed on all three dialects. The test verifies
data preservation, restart, current transfer history and rejection of manual drift.
Server migrations now reseal only after Atlas advances the verified revision.
The v1.3.1 baseline still requires offline transfer and is not an in-place upgrade.

## Privacy correction

The real MinIO privacy test exposed an anonymous-read policy accepted by
`GetBucketPolicyStatus` alone. Core now reads and validates the policy document
as well. The disposable test verifies anonymous HTTP 200 before asserting that
Core rejects the bucket, then removes its probe and bucket. FS public-mode
and symlink rejection are also checked. The Core identity needs
`s3:GetBucketPolicy` permission. Explicit AWS identities are accepted and
wildcard or ambiguous Allow statements are rejected.

`python3 tests/run.py unit` passed 208 entries, lint passed, and
`python3 tests/run.py e2e` passed with 75 registered entries; external cases
require dedicated inputs and may skip.
`go test ./...`, `go vet ./...` and `go build ./...` passed. The focused
privacy race test passed on FS and real MinIO. The six-backend runtime matrix
passed 6/6 under `go test -race -count=1 -tags=core_test_sources` with the
test overlay. All 208 unit entries also passed under the race detector.
Other external tests may skip without their dedicated inputs.
The short performance samples below precede the privacy correction.

## Scope

Run `3xnrwugr` used disposable PostgreSQL 17, MariaDB 11.4, SQLite,
private filesystem directories and a local MinIO S3-compatible service.
The resource inventory is in [the preflight manifest](../tests/evidence/persistence-3xnrwugr-resources.txt).
No deployed database or bucket was used. Atlas v1.3.0 was used for all
three histories. The source baseline for transfer and performance was Core
v1.3.1 (commit 2cc40b2).

## Core checks

| Command | Result |
| --- | --- |
| `python3 tests/run.py unit` | PASS, 208 entries |
| `python3 tests/run.py lint` | PASS |
| `python3 tests/run.py e2e` | PASS, 75 registered entries; external cases require explicit environment and can skip |
| `go test ./...` | PASS |
| `go vet ./...` | PASS |
| `go build ./...` | PASS |
| `go test -race -tags=core_test_sources -overlay <run-overlay> ./... -run <unit-entry-pattern>` | PASS, 208 unit entries |
| `python3 tests/run.py e2e --run '^TestCoordinatorBackendContract$'` | PASS, 3/3 real database backends |
| `go test -race -tags=core_test_sources -overlay <run-overlay> ./infrastructure/db -run 'TestCoordinatorBackendContract\|TestOfflineInitializeServerDatabases'` | PASS, 3/3 Coordinator backends and 2/2 server initialization/drift cases |
| `go test -race -tags=core_test_sources -overlay <run-overlay> ./presentation -run '^TestDisposableBackendRuntimeMatrix$'` | PASS, 6/6 real combinations, including concurrent CAS |
| `python3 tests/run.py e2e --run '^TestObjectStoreContract$'` | PASS, FS and real MinIO, 2/2 backends |
| go test -race -tags=core_test_sources -overlay <run-overlay> ./infrastructure/db -run TestObjectPutReconcilesLostResponse | PASS, 2/2 FS and real MinIO |
| Atlas validate, apply twice and projection diff | PASS, 3/3 dialects; PostgreSQL sequence default verified separately |
| Offline database plan/copy | PASS, 6/6 directed pairs, 18 tables per fixture |
| Interrupted offline copy | PASS, 6/6 pairs; source 3,001 module records retained, destination quarantined |
| Offline object plan/copy/replay | PASS, FS to MinIO and MinIO to FS, 2/2 directions |

The run used fresh databases for each scenario. The Coordinator contract also
checks concurrent claims, takeover, stale fencing, invalid child rollback,
lost acknowledgement and restart. Runtime tests cover upload replay, scoped
records, CAS/ABA, batch rollback, permission and credential revocation,
staging recovery and deletion with a populated cache. Both session modes reject revoked credentials,
and ephemeral sessions are absent after restart. Mid-stream cancellation and
lost object responses are checked on both object backends.

## Performance

A single 5-second sample per version/backend, two workers, on Mac16,12,
10 logical CPUs and 16 GiB RAM. Each sample mixes module reads/CAS, file
reads and session checks. PostgreSQL uses FS object storage. Latencies are
milliseconds. RSS is the process high-water mark in MiB on macOS.

| Backend | Version | Requests | RPS | p50 | p95 | p99 | CPU s | Max RSS MiB | Heap MiB | Errors |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| PostgreSQL/FS | v1.3.1 | 78,744 | 15,748 | 0.102 | 0.366 | 0.590 | 4.26 | 26.3 | 4.47 | 0 |
| PostgreSQL/FS | new | 61,387 | 12,277 | 0.119 | 0.496 | 0.833 | 5.19 | 30.7 | 3.59 | 0 |
| SQLite/FS | v1.3.1 | 21,912 | 4,382 | 0.316 | 1.096 | 1.295 | 9.15 | 42.4 | 2.87 | 0 |
| SQLite/FS | new | 19,153 | 3,830 | 0.320 | 1.153 | 1.674 | 8.14 | 52.3 | 2.77 | 0 |

Throughput fell 22.0% on PostgreSQL and 12.6% on SQLite. p99 rose 41.2%
and 29.3%, respectively. SQL statement counts and lock waits were not
instrumented. No MariaDB baseline exists in v1.3.1. These short samples
do not establish sustained capacity or a performance acceptance threshold.

## Limits

The clean baseline requires an explicit offline transfer from v1.3.1.
An in-place upgrade of that baseline is intentionally rejected. Future
incremental Atlas upgrades have not been tested against a subsequent
released migration. The database-unavailable-at-commit test injects a transaction failure rather than
stopping the server. Real AWS S3 and sustained performance remain unverified.
See [the scenario matrix](../tests/PERSISTENCE-ACCEPTANCE.md).

## Additional commands

- `go test -race -count=1 -tags=core_test_sources -overlay=<run-overlay> ./presentation -run ^TestDisposableBackendRuntimeMatrix$` passed 6/6 combinations and 18/18 failure scenarios.
- `go test -race -count=1 -tags=core_test_sources -overlay=<run-overlay> ./infrastructure/db -run ^TestAtlasIncrementalUpgradeAndDrift$` passed 3/3 synthetic dialect upgrades.

## Instrumented comparison

The [GitHub Actions run](https://github.com/Zubrium/core/actions/runs/50913170557)
compared v1.3.1 with the checkout at 605eab8 on the same hosted Ubuntu
26.04 runner. Each sample ran for 30 seconds with two workers mixing module
reads, CAS writes, file reads and session checks. PostgreSQL used a disposable
PostgreSQL 16 service and filesystem objects. The local SQLite run used
Mac16,12, 10 logical CPUs and 16 GiB RAM. Both runs reported zero errors.

| Host/backend | Version | Requests | RPS | p50 ms | p95 ms | p99 ms | CPU s | Max RSS MiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| GitHub/PG | v1.3.1 | 43,292 | 1,443.0 | 1.699 | 2.280 | 3.974 | 14.16 | 26.84 |
| GitHub/PG | checkout | 38,703 | 1,285.5 | 2.013 | 2.763 | 3.662 | 20.51 | 37.38 |
| GitHub/SQLite | v1.3.1 | 16,063 | 534.9 | 1.732 | 3.802 | 22.045 | 22.90 | 31.27 |
| GitHub/SQLite | checkout | 19,671 | 655.1 | 1.833 | 2.940 | 20.835 | 29.61 | 40.62 |
| macOS/SQLite | v1.3.1 | 51,929 | 1,729.2 | 0.768 | 1.034 | 1.419 | 34.07 | 37.59 |
| macOS/SQLite | checkout | 48,572 | 1,618.8 | 0.781 | 1.155 | 1.806 | 35.63 | 41.63 |

| Host/backend | Version | SQL reads | SQL writes | Other | Contended SQLite gates | Gate wait ms | PG wait samples |
| --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| GitHub/PG | v1.3.1 | 99,783 | 64,968 | 86,584 | — | — | 0/3,000 |
| GitHub/PG | checkout | 108,819 | 58,086 | 77,408 | — | — | 0/3,010 |
| GitHub/SQLite | v1.3.1 | 30,468 | 32,160 | 16,064 | 526 | 670.91 | — |
| GitHub/SQLite | checkout | 46,626 | 39,376 | 19,672 | 674 | 829.81 | — |
| macOS/SQLite | v1.3.1 | 93,258 | 103,891 | 51,930 | 128 | 52.77 | — |
| macOS/SQLite | checkout | 111,671 | 97,176 | 48,572 | 118 | 54.64 | — |

SQL counts use leading keywords. SQLite counts transaction starts but not
driver commit/rollback calls. PostgreSQL lock sampling every 10 ms can miss
short waits. Instrumentation affects both versions. One sample per version
and host cannot establish sustained capacity or a general speedup. The
checkout was 10.9% slower on hosted PostgreSQL, 22.5% faster on hosted SQLite
and 6.4% slower on local SQLite.

Raw measurements with temporary paths removed
[PostgreSQL](../tests/evidence/persistence-comparison-20261221-github-postgres.jsonl),
[hosted SQLite](../tests/evidence/persistence-comparison-20261221-github-sqlite.jsonl),
[local SQLite](../tests/evidence/persistence-comparison-20261221-macos-sqlite.jsonl).

## Release candidate 5 verification

Core commit `a718adc` passed the Go, Atlas, integration and load CI jobs.
A deterministic regression test covers invalidation between the verified
metadata and byte-cache insertion. The read rechecks authorization and the
same immutable object before returning uncached bytes. Changed, revoked or
unavailable metadata fails closed. The original CDN 503 is consistent with
this race, but its exact cause was not independently established.

Three additional hosted comparisons ran the same two-worker, 30-second
mixed workload against v1.3.1 and `a718adc`. Each comparison used separate
fresh PostgreSQL databases and SQLite files. All 12 samples had zero errors.

| CI run | Backend | Baseline RPS | RC5 RPS | Change | Baseline p99 ms | RC5 p99 ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 50936684236 | PostgreSQL | 1182.5 | 1013.8 | -14.3% | 3.433 | 4.309 |
| 50936689090 | PostgreSQL | 2362.1 | 1895.8 | -19.7% | 1.745 | 2.437 |
| 50936695563 | PostgreSQL | 1925.5 | 1612.1 | -16.3% | 2.284 | 3.021 |
| 50936684236 | SQLite | 565.3 | 590.5 | +4.5% | 23.159 | 22.931 |
| 50936689090 | SQLite | 838.8 | 878.7 | +4.8% | 6.994 | 10.871 |
| 50936695563 | SQLite | 835.5 | 832.5 | -0.4% | 10.906 | 10.545 |

PostgreSQL showed 2.79–2.83 SQL reads per request versus 2.28–2.32 for
v1.3.1. CPU time and peak RSS also increased in all three comparisons.
The mixed workload does not establish which individual operation causes the
increase. Lock sampling observed 0–1 waiting samples per 3,000, and can miss
short waits. These short hosted runs do not establish production capacity.

Raw measurements include CPU, RSS, heap, SQL counters and lock samples.
[PostgreSQL](../tests/evidence/persistence-comparison-rc5-postgres.jsonl),
[SQLite](../tests/evidence/persistence-comparison-rc5-sqlite.jsonl).
[Go](https://github.com/Zubrium/core/actions/runs/50934730155),
[integration](https://github.com/Zubrium/core/actions/runs/50934730305),
[Atlas](https://github.com/Zubrium/core/actions/runs/50934730200) and
[load](https://github.com/Zubrium/core/actions/runs/50934730344) passed.

## PostgreSQL write-returning optimization

Per-operation profiling at `7dd5a1c` showed module CAS using 4.07 SQL reads
per operation versus 2.06 on v1.3.1. PostgreSQL now returns the written row
from the insert/update statement. SQLite and MariaDB retain their tested
transactional read after write. CAS, expired recreation and conflict cases
have a focused regression test. The [integration CI](https://github.com/Zubrium/core/actions/runs/50939636645)
passed, including PostgreSQL persistence tests. The dedicated race repeat
uses a separate database in subsequent CI runs.

| CI run | Operation / backend | Baseline RPS | RC6 RPS | Change | SQL reads/request baseline → RC6 | Errors baseline → RC6 |
| --- | --- | ---: | ---: | ---: | --- | --- |
| 50939637136 | CAS / PG | 658.3 | 613.7 | -6.8% | 2.12 → 2.13 | 0 → 0 |
| 50940338639 | CAS / PG | 922.2 | 1038.5 | +12.6% | 2.09 → 2.08 | 0 → 0 |
| 50940348183 | CAS / PG | 592.6 | 674.9 | +13.9% | 2.13 → 2.12 | 0 → 0 |
| 50939645008 | Mixed / PG | 1867.5 | 1635.5 | -12.4% | 2.29 → 2.30 | 0 → 0 |
| 50940343150 | Mixed / PG | 1331.0 | 1139.2 | -14.4% | 2.31 → 2.32 | 0 → 0 |
| 50940353557 | Mixed / PG | 1083.4 | 960.9 | -11.3% | 2.32 → 2.33 | 0 → 0 |
| 50939645008 | Mixed / SQLite | 689.1 | 844.5 | +22.5% | 1.86 → 2.34 | 1 → 0 |
| 50940343150 | Mixed / SQLite | 415.2 | 502.4 | +21.0% | 1.94 → 2.41 | 0 → 0 |
| 50940353557 | Mixed / SQLite | 520.8 | 548.6 | +5.3% | 1.90 → 2.39 | 0 → 0 |

Each sample ran 30 seconds with two workers on hosted runners. The SQLite
baseline error was not classified by the benchmark and that sample should
be interpreted cautiously. The mixed PostgreSQL regression persists despite
eliminating the extra CAS reads. These samples do not establish its cause or
production capacity. Raw measurements include latency, CPU, RSS and lock
samples. [Before](../tests/evidence/persistence-profile-returning-before.jsonl),
[after](../tests/evidence/persistence-profile-returning-after.jsonl).
