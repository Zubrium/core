# Core v2 release acceptance

## Candidate and scope

The published candidate is `v2.0.0-rc.2` at
`58e2da9f36230c92410259855add457b9dfa3395`. Later commits currently change
only test tooling and evidence. The baseline is `v1.4.0-rc.6`.
The stable release is blocked until every mandatory gate passes. Results from
different candidates are identified explicitly.

| Gate | Input and expected result | Evidence and result |
| --- | --- | --- |
| Go, lint, build | Build all packages; run unit, vet, overlay lint and E2E | [Go CI](https://github.com/Zubrium/core/actions/runs/51970485035) PASS; [integration](https://github.com/Zubrium/core/actions/runs/51970485120) PASS |
| Atlas | Fresh install, repeat, drift, foreign format, next revision on 3 dialects | [Atlas CI](https://github.com/Zubrium/core/actions/runs/51970485034) PASS 3/3 |
| Real storage smoke | Same mixed operations on SQLite/PostgreSQL/MariaDB × FS/MinIO | [Smoke](https://github.com/Zubrium/core/actions/runs/51970485063) PASS 6/6 |
| Offline transfer | Dry run, copy, verification, interruption and source preservation | [Transfer CI](https://github.com/Zubrium/core/actions/runs/51970686903) PASS 6/6 directions and 6/6 interruptions |
| Object transfer | FS ↔ MinIO, digest validation, repeat and source preservation | Same transfer CI PASS 2/2 |
| Ephemeral | 1/10/100/1000 clients, 1k/10k/100k records, hot/distributed scope, 1 KiB Get/Put | Local opt-in run 48/48 cells, 0 unexpected errors; [CI workload](https://github.com/Zubrium/core/actions/runs/51971815699) pending |
| SQLite plans | 1,000 records, indexed point lookup and keyset page; WAL, 1s busy timeout and checkpoint | Local `python3 tests/run.py e2e --verbose --run '^TestSQLiteIndexedPlansAndWAL$'` PASS 2/2 plans, WAL and checkpoint |
| Equal-rate comparison | Three interleaved pairs, same rate, ≤5% regression or repeat | [Comparison](https://github.com/Zubrium/core/actions/runs/51970631300) incomplete; SQLite cells failed to sustain the offered rate; targeted diagnostic rerun [51971809199](https://github.com/Zubrium/core/actions/runs/51971809199) |
| Peak | 15 minutes at confirmed sustainable rate, p95 ≤100ms, p99 ≤250ms, errors ≤0.1%, ≥95% offered | [Peak](https://github.com/Zubrium/core/actions/runs/51970627742) in progress; SQLite/MinIO 300 RPS failed early; [targeted repeat](https://github.com/Zubrium/core/actions/runs/51971812603) pending |
| Endurance | 2 hours at 80% of each confirmed peak | Not yet run |
| CDN | Pin published candidate; native storage matrix, full Compose/browser and recovery | [Native matrix](https://github.com/Zubrium/cdn/actions/runs/51970638154) PASS; [browser](https://github.com/Zubrium/cdn/actions/runs/51971564432) pending |

## Local diagnostic comparison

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
