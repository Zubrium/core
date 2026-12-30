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

The [timing diagnostic](https://github.com/Zubrium/core/actions/runs/52683369017)
at 250 RPS showed 0.999/0.996 ms dispatch p95 and 236.611/15.373 ms service
p95 for v2/v3. Visible host I/O pressure (`full`) rose by 5.853/0.408 seconds;
CPU throttling was zero in both samples. No PostgreSQL lock wait was observed
in 6,000 samples per version. This is evidence of differing host I/O pressure,
not proof that it caused the earlier regression. The longer uninstrumented
[comparison](https://github.com/Zubrium/core/actions/runs/52683938356) passed
with three 180-second pairs at 250 RPS. Median v2/v3 p95 was 12.719/10.816 ms,
p99 was 13.320/11.798 ms. The earlier failed result remains recorded above.
This repeat used the same target and tolerance, with longer samples after the
I/O diagnostic. The five other backends passed their 60-second paired runs.

The three additional smoke workloads passed 6/6 each at their smoke settings.
[Read-heavy](https://github.com/Zubrium/core/actions/runs/52681085683),
[write-heavy](https://github.com/Zubrium/core/actions/runs/52681089179), and
[CDN](https://github.com/Zubrium/core/actions/runs/52681092746) do not establish
release-profile capacity. All reported cleanup counts matched the expected
counts for these runs and the peak and recovery runs.

| Peak backend | Offered RPS | Achieved RPS | p95 ms | p99 ms | Errors |
| --- | ---: | ---: | ---: | ---: | ---: |
| MariaDB/FS | 75 | 75.00 | 23 | 29 | 0 |
| MariaDB/MinIO | 75 | 75.00 | 23 | 32 | 0 |
| PostgreSQL/FS | 250 | 249.99 | 10 | 14 | 0 |
| PostgreSQL/MinIO | 250 | 249.98 | 10 | 16 | 0 |
| SQLite/FS | 25 | 25.00 | 11 | 13 | 0 |
| SQLite/MinIO | 50 | 50.00 | 13 | 15 | 0 |

Local `go test ./...`, `go vet ./...`, `go build ./...`,
`python3 tests/run.py lint`, and race-enabled unit and E2E suites passed.
The [recovery matrix](https://github.com/Zubrium/core/actions/runs/52679905051)
passed 6/6, as did [15-minute peak](https://github.com/Zubrium/core/actions/runs/52680225259).
## Two-hour endurance

The [endurance matrix](https://github.com/Zubrium/core/actions/runs/52680228982)
passed 6/6 against the specified SLOs. All six cleanup reports matched their
expected resource counts. No runtime errors or fatal Coordinator events were
reported. These are shared-runner results at 80% of the tested peak targets.

| Backend | Offered RPS | Achieved RPS | p95 ms | p99 ms | Request errors | Samples |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| MariaDB/FS | 60 | 60.000 | 32 | 45 | 0 | 431935 |
| MariaDB/MinIO | 60 | 60.000 | 15 | 20 | 0 | 431966 |
| PostgreSQL/FS | 200 | 199.999 | 8 | 14 | 0 | 1439838 |
| PostgreSQL/MinIO | 200 | 199.682 | 17 | 71 | 16 | 1437531 |
| SQLite/FS | 20 | 20.000 | 14 | 16 | 0 | 143984 |
| SQLite/MinIO | 40 | 40.000 | 14 | 17 | 0 | 287958 |

The 16 PostgreSQL/MinIO errors were HTTP 503s within a 75 ms arrival window
at 06:10:01 UTC. The harness logged resource queue timeouts. Interactive
admission recorded 16 rejections and background admission recorded four.
The request error rate was 0.001113%, below the 0.1% SLO. No PostgreSQL lock
or I/O wait was present in the adjacent periodic samples. The available
evidence does not identify which resource holders caused the wait. Long-lived
advisory connections during file transfers are a possible contributor and
require targeted reproduction before attributing the incident to them.
