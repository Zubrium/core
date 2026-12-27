# Core v2 release acceptance

See [v2.0.1 recovery and performance evidence](CORE-V2-RECOVERY.md) for the Coordinator patch.

## Candidate and scope

The v2.0.0 runtime matches [v2.0.0-rc.4](https://github.com/Zubrium/core/tree/v2.0.0-rc.4)
at `3b63a49`. The baseline is `v1.4.0-rc.6`. Subsequent changes cover documentation and test diagnostics only.
The CDN QA report tracks final pin verification.

| RC.4 check | Result |
| --- | --- |
| Local `python3 tests/run.py unit` and repeat with `GOFLAGS=-race` | 226/226 each |
| Local `python3 tests/run.py e2e --verbose` | 42/81 passed, 39 skipped |
| Local `python3 tests/run.py lint`, `go test ./...`, `go vet ./...`, `go build ./...` | 4/4 |
| Hosted checks | [Go](https://github.com/Zubrium/core/actions/runs/51997642966), [integration](https://github.com/Zubrium/core/actions/runs/51997642946), [Atlas](https://github.com/Zubrium/core/actions/runs/51997642905), [transfer](https://github.com/Zubrium/core/actions/runs/51997642997) passed. Optional AWS S3 skipped |
| Storage | [6/6 real smoke](https://github.com/Zubrium/core/actions/runs/51997643005), [load](https://github.com/Zubrium/core/actions/runs/51997643022) passed |
| Comparison | [6/6](https://github.com/Zubrium/core/actions/runs/52026811858) after fixing the benchmark timer import in [the failed comparison](https://github.com/Zubrium/core/actions/runs/52026477737) |
| CDN | [Native 6/6](https://github.com/Zubrium/cdn/actions/runs/52026595427), [browser 34/34 and WEB-038 1/1](https://github.com/Zubrium/cdn/actions/runs/52026595353), [Compose and Lighthouse 2/2 routes](https://github.com/Zubrium/cdn/actions/runs/52026594814), [Go CI](https://github.com/Zubrium/cdn/actions/runs/52028008263) |
| Peak | [5/6](https://github.com/Zubrium/core/actions/runs/52026474699) plus [PostgreSQL/FS repeat 1/1](https://github.com/Zubrium/core/actions/runs/52026832420) |
| Endurance | [5/6](https://github.com/Zubrium/core/actions/runs/52026471684) and [SQLite/MinIO repeat](https://github.com/Zubrium/core/actions/runs/52028089391) failed at 80 RPS. [40 RPS](https://github.com/Zubrium/core/actions/runs/52041469380) passed | |

## RC.4 paired comparison

Three 60-second samples per version on each four-logical-CPU Linux runner.
The medians passed the 5% regression check in the first round on all six runners.

| Backend | Offered RPS | Baseline p95 ms | RC.4 p95 ms | Baseline p99 ms | RC.4 p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| mariadb-fs | 50 | 45.654 | 31.736 | 104.909 | 36.925 |
| mariadb-minio | 50 | 43.719 | 25.689 | 94.755 | 27.547 |
| postgres-fs | 50 | 53.775 | 14.842 | 103.524 | 56.685 |
| postgres-minio | 50 | 42.409 | 13.457 | 93.622 | 14.134 |
| sqlite-fs | 10 | 33.488 | 12.67 | 93.182 | 13.672 |
| sqlite-minio | 10 | 36.036 | 16.976 | 103.104 | 18.248 |

## RC.4 peak

900 s at 100 or 300 RPS. The first PostgreSQL/FS attempt stopped after
29.55 s with 156 errors in 8,685 samples, p95/p99 216/546 ms. The harness
logged queue saturation or timeout. The repeat used unchanged runtime code.
PostgreSQL/MinIO stayed within the 0.1% error budget despite queue errors.

| Backend | Samples | RPS | p50 ms | p95 ms | p99 ms | Errors |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| mariadb-fs | 89871 | 99.95 | 5 | 33 | 67 | 0 |
| mariadb-minio | 89922 | 100.00 | 4 | 26 | 35 | 0 |
| postgres-fs repeat | 269786 | 299.97 | 1 | 12 | 13 | 0 |
| postgres-minio | 269653 | 299.93 | 2 | 25 | 43 | 16 |
| sqlite-fs | 89675 | 99.74 | 2 | 18 | 97 | 0 |
| sqlite-minio | 89735 | 99.78 | 1 | 17 | 21 | 0 |

## RC.4 endurance

7200 seconds at 80% of each selected peak. SQLite/MinIO failed twice
at 80 RPS. The first run stopped after 305 s (46 errors in 23,958 samples).
The full repeat had 7 errors in 573,886 samples, no runtime failures,
and p95/p99 of 114/327 ms above 100/250 ms. Queue errors occurred.
The earlier fixture could mask failed principal lookups as invalid identity.
These observations do not establish a root cause for the original CDN exit.

The separate [SQLite/MinIO 50 RPS peak](https://github.com/Zubrium/core/actions/runs/52041465903)
passed with 44,952 samples, p95/p99 of 19/22 ms and zero errors.
Only the 50/40 pair passed for this backend. The initial 100/80 matrix
remains 5/6 after retries. Other backends kept their original targets.
All downloaded peak and endurance cleanup counts matched the manifests.

| Backend | Samples | RPS | p50 ms | p95 ms | p99 ms | Errors |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| mariadb-fs | 575939 | 80.00 | 4 | 26 | 27 | 0 |
| mariadb-minio | 575905 | 80.00 | 6 | 36 | 56 | 0 |
| postgres-fs | 1727841 | 240.00 | 1 | 14 | 21 | 0 |
| postgres-minio | 1719345 | 238.82 | 2 | 60 | 229 | 57 |
| sqlite-fs | 575919 | 80.00 | 2 | 25 | 35 | 0 |
| sqlite-minio | 287964 | 40.00 | 2 | 20 | 26 | 0 |

## RC.3 reference results at `4899d08`

| Gate | Input and expected result | Evidence and result |
| --- | --- | --- |
| Go, lint, build | Build all packages; run unit, vet, overlay lint and E2E | [Go CI](https://github.com/Zubrium/core/actions/runs/51973703365) PASS; [integration](https://github.com/Zubrium/core/actions/runs/51973703267) PASS |
| Atlas | Fresh install, repeat, drift, foreign format, next revision on 3 dialects | [Atlas CI](https://github.com/Zubrium/core/actions/runs/51973703284) PASS 3/3 |
| Real storage smoke | Same mixed operations on SQLite/PostgreSQL/MariaDB × FS/MinIO | [Smoke](https://github.com/Zubrium/core/actions/runs/51973703315) PASS 6/6 |
| Offline transfer | Dry run, copy, verification, interruption and source preservation | [Transfer CI](https://github.com/Zubrium/core/actions/runs/51973703237) PASS 6/6 directions and 6/6 interruptions |
| Object transfer | FS ↔ MinIO, digest validation, repeat and source preservation | Same transfer CI PASS 2/2 |
| Ephemeral | 1/10/100/1000 clients, 1k/10k/100k records, hot/distributed scope, 1 KiB Get/Put | Local opt-in run 48/48 cells, 0 unexpected errors; [CI workload](https://github.com/Zubrium/core/actions/runs/51971815699) PASS on pre-RC.3 workload code |
| SQLite plans | 1,000 records, indexed point lookup and keyset page; WAL, 1s busy timeout and checkpoint | Local `python3 tests/run.py e2e --verbose --run '^TestSQLiteIndexedPlansAndWAL$'` PASS 2/2 plans, WAL and checkpoint |
| Equal-rate comparison | Three 60s pairs per backend, 5% tolerance | [5/6](https://github.com/Zubrium/core/actions/runs/51973626466) plus [PostgreSQL/MinIO](https://github.com/Zubrium/core/actions/runs/51974844545) after TCP readiness fix, 6/6 at rates below |
| Peak | 900 seconds, p95 ≤100ms, p99 ≤250ms, errors ≤0.1%, ≥95% offered | [First run](https://github.com/Zubrium/core/actions/runs/51973877351) 3/6. Repeat passed for [MariaDB/FS](https://github.com/Zubrium/core/actions/runs/51975275788) at 100 and [PostgreSQL/MinIO](https://github.com/Zubrium/core/actions/runs/51974847935) at 300. [Additional runs](https://github.com/Zubrium/core/actions/runs/51975818539) include SQLite/FS at 50 and PostgreSQL/FS at 300. [SQLite/FS 100 repeat](https://github.com/Zubrium/core/actions/runs/51991250855) PASS, 89738 samples at 99.78 RPS, p50/p95/p99 1/15/23 ms, zero errors |
| Endurance | 7200 seconds at 80% | [6/6](https://github.com/Zubrium/core/actions/runs/51973890905) at 80 RPS except PostgreSQL/MinIO at 240. [PostgreSQL/FS 240](https://github.com/Zubrium/core/actions/runs/51991247208) PASS |
| CDN | Pin published candidate, native matrix and browser | [Native](https://github.com/Zubrium/cdn/actions/runs/51992167957) PASS 6/6 including two-CPU SQLite/FS upload, submit and replay. [Browser](https://github.com/Zubrium/cdn/actions/runs/51995218647) PASS 34/34 including media, WEB-038 PASS 1/1, cleanup PASS |

## Mixed workload medians in milliseconds

The old SQLite baseline failed at 50 RPS on CI. The paired comparison at 10 RPS establishes no result at 50. The [capacity sweep](https://github.com/Zubrium/core/actions/runs/51974005280) encountered overload. Passing rates are observations on shared runners.

| Backend | Offered RPS | rc.6 p95 | RC.3 p95 | rc.6 p99 | RC.3 p99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| mariadb-fs | 50 | 45.885 | 35.821 | 105.437 | 37.31 |
| mariadb-minio | 50 | 47.21 | 47.247 | 107.998 | 50.127 |
| postgres-fs | 50 | 64.182 | 21.738 | 111.956 | 107.029 |
| sqlite-fs | 10 | 38.611 | 17.701 | 99.139 | 30.53 |
| sqlite-minio | 10 | 49.02 | 17.767 | 108.305 | 47.909 |
| postgres-minio | 50 | 35.659 | 22.429 | 94.9 | 25.1 |

## RC.3 two-hour endurance

[Run 51973890905](https://github.com/Zubrium/core/actions/runs/51973890905).
Latency in ms from summary.json. Heap (bytes) and goroutines are medians
of metrics.jsonl samples 601–1200 and the final 600 samples (about 20 min
per window). Queue is the largest observed queued task count.

| Backend | Offered RPS | Requests | p95 | p99 | Heap start → end | Goroutines start → end | Queue |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| SQLite/FS | 80 | 575942 | 15 | 20 | 3332552 → 3325716 | 55 → 55 | 1 |
| SQLite/MinIO | 80 | 575925 | 27 | 38 | 3412028 → 3420332 | 59 → 59 | 1 |
| PostgreSQL/FS | 80 | 575915 | 18 | 22 | 4245912 → 4465524 | 56 → 56 | 1 |
| PostgreSQL/MinIO | 240 | 1722786 | 38 | 177 | 5152728 → 5142828 | 92 → 94 | 3 |
| MariaDB/FS | 80 | 575890 | 50 | 84 | 3390060 → 3508316 | 60 → 60 | 2 |
| MariaDB/MinIO | 80 | 575939 | 26 | 29 | 3530428 → 3461164 | 64 → 63 | 1 |

All six profiles recorded zero request and runtime errors. Final submitted
and completed workflow counts matched. No expired running leases appeared
in the database samples. Sampling can miss transient events between reads.

## Earlier RC.2 local diagnostic comparison

macOS arm64, Go 1.26.4, `GOMAXPROCS=2`, SQLite/FS, 50 offered RPS,
15 seconds per sample, three interleaved samples per version. This is a
short local diagnostic and does not replace the 60-second six-backend CI gate.

| Median | v1.4.0-rc.6 | v2 candidate |
| --- | ---: | ---: |
| Completed RPS | 49.981 | 49.983 |
| p95 ms | 47.093 | 42.482 |
| p99 ms | 97.124 | 89.999 |
| Errors / missed | 0 / 0 | 0 / 0 |

## Operational limits

All storage tests use disposable databases, temporary file roots and uniquely
named run resources. Preflight and cleanup manifests are uploaded with each CI
run. MinIO is S3-compatible; AWS S3 is a separate optional gate. Short smoke
and diagnostic runs do not establish peak or endurance. Runner CPU and storage
contention can affect latency, so comparisons require repeated medians on the
same runner and offered rate. Failed or skipped checks are not passes.

## Recovery on the v2.0.0 runtime

[First matrix](https://github.com/Zubrium/core/actions/runs/52056236618)
failed 6/6. The test restarted the runtime with the HTTP request context.
Request completion shut down the task pool. PostgreSQL/FS also encountered
a failed read immediately after reconnect. The fixture now uses its lifetime
context and bounds the reconnect probe to six attempts. No product code
changed. This test failure does not establish the cause of the CDN incident.

[Repeat at 907aad6](https://github.com/Zubrium/core/actions/runs/52056750440)
passed 6/6 with 15/15 recovery probes. Run with
`gh workflow run real-storage.yml --ref main -f profile=recovery`.
Each run restarts Core and interrupts SQL (SQLite writer lock, otherwise
loopback connection drop). MinIO runs also interrupt object requests.
After each fault the harness reads the seed record and file, checks same-key
replay and completes a workflow. It checks another workflow after traffic
ends. PostgreSQL reported one invalidation listener disconnect on each run.
The probes establish successful work after reconnection, without proving
cross-process cache invalidation. The traffic column includes injected outages.

| Backend | Probes | Coordinator fatal | Traffic errors / samples | Removed / expected |
| --- | ---: | ---: | ---: | ---: |
| mariadb-fs | 2/2 | 0 | 0 / 8134 | 2/2 |
| mariadb-minio | 3/3 | 0 | 33 / 7379 | 4/4 |
| postgres-fs | 2/2 | 0 | 1 / 8145 | 2/2 |
| postgres-minio | 3/3 | 0 | 28 / 8160 | 4/4 |
| sqlite-fs | 2/2 | 0 | 0 / 8416 | 0/0 |
| sqlite-minio | 3/3 | 0 | 55 / 7689 | 2/2 |

Local regression passed 3/3 with
`go test -race -tags='core_load_harness core_test_sources' ./tests/load/bench -run TestRestartSurvivesFaultRequestCancellation -count=3`.

## Endurance memory observations

Split each full two-hour metrics.jsonl above into six consecutive groups
of equal sample count. Ranges show minimum and maximum group medians.
Go HeapAlloc excludes other process memory. RSS was not recorded here.
Median workflow queue depth was zero in every group.

| Backend | Target RPS | Samples | Heap MiB | Goroutines |
| --- | ---: | ---: | ---: | ---: |
| mariadb-fs | 80 | 3594 | 3.2–3.3 | 59 |
| mariadb-minio | 80 | 3590 | 3.3–3.4 | 64–65 |
| postgres-fs | 240 | 3587 | 4.2–5.0 | 85–86 |
| postgres-minio | 240 | 3575 | 4.9–5.3 | 93–96 |
| sqlite-fs | 80 | 3587 | 3.1–3.2 | 55 |
| sqlite-minio (latency failure) | 80 | 3583 | 3.2–3.3 | 59–60 |
| sqlite-minio | 40 | 3593 | 3.1–3.2 | 57 |
