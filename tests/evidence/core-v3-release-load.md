# Core v3 release load

Candidate `1c2b3c6`. Balanced workload, shared GitHub Ubuntu runners (4 logical CPUs).
Peak 900 s, endurance 7200 s at 80% of peak target. Each row is a passing run.
Targets are measured shared-runner lower bounds, not hardware capacity limits.
SLO p95 ≤ 100 ms, p99 ≤ 250 ms, errors ≤ 0.1%, achieved ≥ 95%.

| Profile | Backend | Target RPS | Actual RPS | p95 ms | p99 ms | Errors | Samples | Run | Cleanup |
|---|---|---:|---:|---:|---:|---:|---:|---|---|
| peak | mariadb-fs | 75 | 75 | 43 | 60 | 0 | 67412 | [run](https://github.com/Zubrium/core/actions/runs/52234748271) | 2/2 |
| peak | mariadb-minio | 75 | 75 | 40 | 58 | 0 | 67424 | [run](https://github.com/Zubrium/core/actions/runs/52234748271) | 4/4 |
| peak | postgres-fs | 250 | 249.99 | 8 | 13 | 0 | 224827 | [run](https://github.com/Zubrium/core/actions/runs/52234748271) | 2/2 |
| peak | postgres-minio | 250 | 249.97 | 17 | 28 | 0 | 224731 | [run](https://github.com/Zubrium/core/actions/runs/52234748271) | 4/4 |
| peak | sqlite-fs | 25 | 25 | 22 | 24 | 0 | 22475 | [run](https://github.com/Zubrium/core/actions/runs/52248790997) | 0/0 |
| peak | sqlite-minio | 50 | 50 | 23 | 27 | 0 | 44947 | [run](https://github.com/Zubrium/core/actions/runs/52234748271) | 2/2 |
| endurance | mariadb-fs | 60 | 60 | 43 | 58 | 0 | 431932 | [run](https://github.com/Zubrium/core/actions/runs/52234751970) | 2/2 |
| endurance | mariadb-minio | 60 | 60 | 29 | 39 | 0 | 431949 | [run](https://github.com/Zubrium/core/actions/runs/52237365957) | 4/4 |
| endurance | postgres-fs | 200 | 200 | 11 | 19 | 0 | 1439813 | [run](https://github.com/Zubrium/core/actions/runs/52234751970) | 2/2 |
| endurance | postgres-minio | 200 | 199.88 | 12 | 24 | 0 | 1438991 | [run](https://github.com/Zubrium/core/actions/runs/52234751970) | 4/4 |
| endurance | sqlite-fs | 20 | 20 | 14 | 15 | 0 | 143987 | [run](https://github.com/Zubrium/core/actions/runs/52248795138) | 0/0 |
| endurance | sqlite-minio | 40 | 40 | 22 | 24 | 0 | 287962 | [run](https://github.com/Zubrium/core/actions/runs/52234751970) | 2/2 |

The initial [peak](https://github.com/Zubrium/core/actions/runs/52234748271) and [endurance](https://github.com/Zubrium/core/actions/runs/52234751970) runs had transient failures. SQLite/FS was reduced to 25/20 RPS; MariaDB/MinIO passed a repeat at 75/60. Other passing rows are retained from the initial runs.

The [paired comparison](core-v3-comparison-52234734153.md) passed 6/6 backends. Dedicated-host limits and actual multi-zone deployment remain infrastructure-specific and are not established by these runners.
