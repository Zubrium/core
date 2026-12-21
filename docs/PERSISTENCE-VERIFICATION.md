# Persistence verification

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
