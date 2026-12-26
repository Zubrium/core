# Core v2 release acceptance

## Candidate and scope

The published candidate is `v2.0.0-rc.3` at
`4899d08fbb6369dbe4e129f7ae4795e33782aa49`. Later commits currently change
only test tooling and evidence. The baseline is `v1.4.0-rc.6`.
The stable release is blocked until every mandatory gate passes. Results from
different candidates are identified explicitly.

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
| Peak | 900 seconds, p95 ≤100ms, p99 ≤250ms, errors ≤0.1%, ≥95% offered | [First run](https://github.com/Zubrium/core/actions/runs/51973877351) 3/6. Repeat passed for [MariaDB/FS](https://github.com/Zubrium/core/actions/runs/51975275788) at 100 and [PostgreSQL/MinIO](https://github.com/Zubrium/core/actions/runs/51974847935) at 300. [Additional runs](https://github.com/Zubrium/core/actions/runs/51975818539) include SQLite/FS at 50 and PostgreSQL/FS at 300. [SQLite/FS 100 repeat](https://github.com/Zubrium/core/actions/runs/51991250855) pending |
| Endurance | 7200 seconds at 80% | [6/6](https://github.com/Zubrium/core/actions/runs/51973890905) at 80 RPS except PostgreSQL/MinIO at 240. [PostgreSQL/FS 240](https://github.com/Zubrium/core/actions/runs/51991247208) pending |
| CDN | Pin published candidate, native matrix and browser | [Native](https://github.com/Zubrium/cdn/actions/runs/51973832463) PASS. [Browser](https://github.com/Zubrium/cdn/actions/runs/51975227603) failed during fixture import, cleanup passed |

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
