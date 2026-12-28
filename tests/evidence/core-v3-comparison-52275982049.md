# [Mixed load comparison](https://github.com/Zubrium/core/actions/runs/52275982049)

b8d758e vs 2b7a425, Linux x86_64, 4 logical CPUs, three paired 60s samples per round. Three repeated failures out of six backends. Medians in milliseconds for the second round.

| Backend | Offered RPS | Baseline p95 | Candidate p95 | Baseline p99 | Candidate p99 | file-write p95 old → new |
|---|---:|---:|---:|---:|---:|---:|
| PostgreSQL MinIO | 250 | 15.669 | 16.476 | 17.302 | 18.003 | 18.213 → 18.885 |
| MariaDB FS | 75 | 37.136 | 39.405 | 97.765 | 155.821 | 69.083 → 105.176 |

SQLite FS and MariaDB MinIO recovered on repeat. PostgreSQL FS exceeded p95 and p99 in round one and p95 in round two. SQLite MinIO passed on the first round. File metadata lookup is an optimization candidate. MariaDB FS upload and module CAS also slowed down. These samples do not isolate causality. Keep release blocked pending fresh comparison.
