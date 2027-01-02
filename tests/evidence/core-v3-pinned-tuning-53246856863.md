# Core pinned admission calibration

Source [GitHub Actions 53246856863](https://github.com/Zubrium/core/actions/runs/53246856863), commit `e718d8c`. Four disposable backend jobs completed. Each job ran six 600 offered RPS stages in order a4, a12, a16, b16, b12, b4. Ordinary admission slots 24, SQL connections 64. Stage may abort early on excessive errors. Workflow success means all measurements were collected, not that every stage passed.

| Backend | Pinned slots | Round | Successful RPS | p95 ms | p99 ms | Errors % |
|---|---:|:---:|---:|---:|---:|---:|
| postgres-fs | 4 | a | 598.4 | 12 | 23 | 0.000 |
| postgres-fs | 4 | b | 597.4 | 12 | 22 | 0.000 |
| postgres-fs | 12 | a | 597.4 | 11 | 22 | 0.000 |
| postgres-fs | 12 | b | 597.0 | 11 | 23 | 0.000 |
| postgres-fs | 16 | a | 597.9 | 11 | 21 | 0.000 |
| postgres-fs | 16 | b | 596.7 | 13 | 26 | 0.000 |
| postgres-s3mock | 4 | a | 588.3 | 66 | 211 | 0.397 |
| postgres-s3mock | 4 | b | 479.8 | 421 | 1273 | 16.163 |
| postgres-s3mock | 12 | a | 582.5 | 97 | 281 | 0.992 |
| postgres-s3mock | 12 | b | 553.4 | 205 | 497 | 3.641 |
| postgres-s3mock | 16 | a | 555.2 | 179 | 452 | 5.002 |
| postgres-s3mock | 16 | b | 562.3 | 131 | 336 | 1.886 |
| sqlite-fs | 4 | a | 595.1 | 33 | 130 | 0.252 |
| sqlite-fs | 4 | b | 531.3 | 189 | 950 | 9.804 |
| sqlite-fs | 12 | a | 595.9 | 27 | 79 | 0.110 |
| sqlite-fs | 12 | b | 577.0 | 74 | 321 | 2.990 |
| sqlite-fs | 16 | a | 596.1 | 27 | 74 | 0.144 |
| sqlite-fs | 16 | b | 575.7 | 83 | 391 | 3.404 |
| sqlite-s3mock | 4 | a | 599.5 | 4 | 7 | 0.000 |
| sqlite-s3mock | 4 | b | 599.4 | 5 | 7 | 0.000 |
| sqlite-s3mock | 12 | a | 598.6 | 4 | 7 | 0.000 |
| sqlite-s3mock | 12 | b | 599.1 | 4 | 7 | 0.000 |
| sqlite-s3mock | 16 | a | 599.2 | 4 | 7 | 0.000 |
| sqlite-s3mock | 16 | b | 599.0 | 4 | 7 | 0.000 |

SLO latency p95 ≤ 100 ms, p99 ≤ 250 ms, errors ≤ 0.1%. PostgreSQL FS and SQLite S3 mock passed the latency/error limits in 6/6 stages each. PostgreSQL S3 mock and SQLite FS passed 0/6 each. These short calibration stages do not establish the 15-minute or two-hour release targets. S3 mock is not real S3. Shared runner and generator capacity affect interpretation. Full raw metrics are retained in the run artifacts for the configured retention period.
