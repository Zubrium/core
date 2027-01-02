# Paired Core storage comparison: 5d2afa3

Candidate `5d2afa3` versus `e0e9963` (RC6), three interleaved 60 s samples per version, 600 offered operations/s. Each sample has fresh storage. Budgets: 24 resource slots, 48 SQL connections, 16 pinned connections. Hosted four CPU runners; MinIO is not real S3.

[Workflow and artifacts](https://github.com/Zubrium/core/actions/runs/53310069365). Each backend must pass all sample gates before the 5% median regression comparison is valid. Saturation in both versions is inconclusive, not a pass.

| Backend | Decision | Old p95 / p99 ms | New p95 / p99 ms |
|---|---|---:|---:|
| mariadb-fs | pass | 9.918 / 11.084 | 9.947 / 11.187 |
| mariadb-minio | pass | 12.501 / 14.986 | 11.733 / 13.727 |
| postgres-fs | inconclusive | — | — |
| postgres-minio | inconclusive | — | — |
| sqlite-fs | pass | 7.842 / 10.081 | 7.864 / 10.161 |
| sqlite-minio | inconclusive | — | — |

3/6 valid passes; 3/6 inconclusive due to missed operations in both versions. Lower-rate repeats are required for those backends. Peak and endurance are separate gates.
