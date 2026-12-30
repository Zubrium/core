# Comparison of `6a74ff2`

The focused [PostgreSQL/MinIO comparison](https://github.com/Zubrium/core/actions/runs/52679901205)
passed at 250 offered RPS. Median p95 was 13.024 ms on v2 and 12.694 ms on
v3; p99 was 13.611 ms and 13.823 ms. Both had zero errors and missed requests.
The [full comparison](https://github.com/Zubrium/core/actions/runs/52681081996)
passed five of six backends. PostgreSQL/FS failed the first round's p95 check
and the second round stopped when the baseline missed 16 of 15,000 requests.
No pass is recorded for that backend.

| PostgreSQL/FS | v2 p95 ms | v3 p95 ms | v2 p99 ms | v3 p99 ms |
| --- | ---: | ---: | ---: | ---: |
| Round 1 median | 70.791 | 138.772 | 340.031 | 338.018 |
| Round 2, sample 1 | 112.266 | 78.138 | 279.613 | 341.701 |
| Round 2, sample 2 | 312.189 | 381.272 | 720.443 | 709.553 |

Both revisions showed large sample-to-sample variation. The cause is not
established by these measurements. The follow-up diagnostic records dispatch,
worker queue and service time separately, along with visible Linux host and
cgroup counter deltas. Those counters are not per-process measurements and
diagnostic runs cannot replace uninstrumented release comparisons.

Local `go test ./...`, `go vet ./...`, `go build ./...`,
`python3 tests/run.py lint`, and race-enabled unit and E2E suites passed.
The [recovery matrix](https://github.com/Zubrium/core/actions/runs/52679905051)
passed 6/6, as did [15-minute peak](https://github.com/Zubrium/core/actions/runs/52680225259).
The [two-hour endurance](https://github.com/Zubrium/core/actions/runs/52680228982)
was still running when this record was written.
