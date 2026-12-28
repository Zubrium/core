# Core v3 paired comparison 52234734153

[GitHub Actions](https://github.com/Zubrium/core/actions/runs/52234734153),
candidate `1c2b3c6`, baseline `v2.0.1`. Six shared Ubuntu runners with four logical CPUs.
Three interleaved 60 s samples per version. A failed first round was repeated once.
The common operation mix is fixed in the identical comparison harness. v3 uses
its owner-scoped Wait notification API for workflow completion; v2 polls Get.
The table contains the final accepted round medians. Ratios are v3/v2.
The gate allows at most 5% regression in throughput, p95 and p99.

| Backend | Target RPS | Round | v2 p95 ms | v3 p95 ms | v2 p99 ms | v3 p99 ms | RPS ratio | p95 ratio | p99 ratio |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| mariadb-fs | 75 | 1 | 26.014 | 26.202 | 28.577 | 29.198 | 1.000 | 1.007 | 1.022 |
| mariadb-minio | 75 | 1 | 51.751 | 52.634 | 55.820 | 57.700 | 1.000 | 1.017 | 1.034 |
| postgres-fs | 250 | 2 | 13.289 | 13.271 | 14.159 | 14.458 | 1.000 | 0.999 | 1.021 |
| postgres-minio | 250 | 2 | 27.955 | 25.812 | 301.576 | 267.495 | 1.000 | 0.923 | 0.887 |
| sqlite-fs | 50 | 1 | 13.083 | 11.759 | 14.114 | 13.009 | 1.000 | 0.899 | 0.922 |
| sqlite-minio | 50 | 1 | 13.559 | 14.111 | 14.343 | 15.041 | 1.000 | 1.041 | 1.049 |

All six passed. Shared-runner results do not establish dedicated-host capacity.
Earlier candidates had confirmed regressions; Coordinator admission, root
completion and state polling were optimized before this run.
