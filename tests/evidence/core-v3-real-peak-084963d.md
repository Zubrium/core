# Core Balanced real storage peak, 084963d

[Run 53311725860](https://github.com/Zubrium/core/actions/runs/53311725860) tested runtime `5d2afa3`; `084963d` changes evidence only. Hosted shared runners, 900 s per backend. Budgets: 24 resource slots, 48 SQL connections, 16 pinned connections. MinIO is S3-compatible, not AWS S3.

| Backend | Offered RPS | Successful RPS | Samples | Errors | p95 / p99 ms |
|---|---:|---:|---:|---:|---:|
| mariadb-fs | 600 | 599.986 | 540000 | 13 | 24 / 43 |
| mariadb-minio | 450 | 450.000 | 405000 | 0 | 15 / 25 |
| postgres-minio | 600 | 599.999 | 539999 | 0 | 17 / 29 |
| sqlite-minio | 600 | 600.000 | 540000 | 0 | 6 / 10 |

4/4 stages passed declared SLOs. MariaDB/MinIO used 450/s after 600/s failed short calibration. A passing peak does not establish endurance.
