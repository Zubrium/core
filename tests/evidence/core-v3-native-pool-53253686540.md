# Native PostgreSQL pool reads

[Core real storage matrix 53253686540](https://github.com/Zubrium/core/actions/runs/53253686540) ran revision `4c037ad` on six GitHub-hosted jobs. This was an observational Balanced smoke run, not the 600 RPS release gate. Each stage requested 30 seconds with 10 users and a 5-second ramp. Results are reported by the harness. Each job uploaded its preflight, cleanup and raw samples.

| Backend | Successful RPS | p95 ms | p99 ms | Errors |
|---|---:|---:|---:|---:|
| mariadb-fs | 91.46 | 8 | 15 | 0 |
| mariadb-minio | 90.16 | 15 | 24 | 0 |
| postgres-fs | 89.71 | 14 | 29 | 0 |
| postgres-minio | 90.11 | 17 | 28 | 0 |
| sqlite-fs | 86.80 | 14 | 187 | 0 |
| sqlite-minio | 82.15 | 17 | 467 | 0 |

All six jobs passed. Different workloads and durations prevent direct comparison with the 600 RPS diagnostic sample. PostgreSQL transactions retain their existing implementation. The native pool path maps no-row errors to the Core SQL contract.
