# Core runtime diagnostic sample

[GitHub Actions 53252697998](https://github.com/Zubrium/core/actions/runs/53252697998) collected six candidate-only 90-second samples at 600 scheduled operations/s. Revision `17ee49b`. All jobs collected evidence successfully. The individual gates below report the measured results. SQL stack tracing, mutex profiling and block profiling add overhead. These direct mixed-operation samples do not establish HTTP release capacity.

| Backend | Successful RPS | p95 ms | p99 ms | Errors | Missed | CPU s | Max RSS | Gate |
|---|---:|---:|---:|---:|---:|---:|---:|:---:|
| mariadb-fs | 599.9 | 27.4 | 32.6 | 0 | 0 | 80.7 | 54188 KiB | yes |
| mariadb-minio | 600.0 | 16.8 | 20.2 | 0 | 0 | 66.6 | 60048 KiB | yes |
| postgres-fs | 585.4 | 224.2 | 677.7 | 0 | 846 | 91.8 | 65608 KiB | no |
| postgres-minio | 599.9 | 27.4 | 100.9 | 0 | 0 | 103.0 | 70424 KiB | yes |
| sqlite-fs | 585.3 | 17.0 | 415.5 | 95 | 1321 | 53.1 | 70988 KiB | no |
| sqlite-minio | 600.0 | 6.1 | 6.9 | 0 | 0 | 58.0 | 75824 KiB | yes |

PostgreSQL SQL traces identify credential lookups among the frequent queries. PostgreSQL pool-level single-row reads were subsequently moved to the native driver for measurement. SQLite FS showed substantial cumulative writer acquisition waits. MariaDB SQL counters were zero in this instrumentation, so they cannot establish absence of SQL activity. Raw profiles and windows are in the workflow artifacts. The diagnostic runs use MinIO where indicated, not a production S3 service.
