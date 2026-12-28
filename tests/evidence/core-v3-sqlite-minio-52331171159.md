# SQLite and MinIO endurance with storage timing

[GitHub Actions run 52331171159](https://github.com/Zubrium/core/actions/runs/52331171159),
commit `e9911dc`, used a disposable SQLite database and MinIO instance on a
shared GitHub runner. The load harness applied the storage timing overlay. It
ran for 7,199 seconds with an offered target of 40 RPS.

| Measurement | Result | Gate |
| --- | ---: | ---: |
| Successful and failed samples | 287,897 | — |
| Achieved RPS | 39.991 | at least 38 |
| Errors | 7, or 0.00243% | at most 0.1% |
| p50 / p95 / p99 | 2 / 91 / 256 ms | p95 ≤ 100, p99 ≤ 250 ms |
| Runtime and Coordinator fatal errors | 0 | 0 |

All seven failed requests returned HTTP 503 after 1,000–1,001 ms. They covered
six operation types. The harness log classified them as unavailable and did
not reveal their underlying cause. The configured resource admission wait was
one second, but these observations do not prove which internal wait expired.

The SQLite timing recorded 425,025 commits, with 349 above 250 ms and a maximum
of 779 ms. Writer admission recorded 541,697 calls, with 286 above 250 ms and
a maximum of 730 ms. These are aggregate measurements. They do not prove that a
particular slow commit caused a particular HTTP error. Resource admission
recorded eight interactive and two background rejections, with no critical
rejections. The SQLite connection pool reported zero connection waits. These
counts overlap the failure window but are not correlated to individual HTTP
responses. The timing overlay may also affect the measured latency.

The gate failed on p99. The job reports removal of its MinIO process and data
(2/2). Local analysis used uniquely named temporary directories and removed
them. This run predates later Coordinator and balancing changes and does not
establish current-head performance or a dedicated-host capacity limit.
