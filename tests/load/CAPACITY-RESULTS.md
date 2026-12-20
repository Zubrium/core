# Coordinator capacity results

## Core v1.1.2

[GitHub Actions capacity run](https://github.com/Zubrium/core/actions/runs/50559763543) tested commit `299367e` on independent GitHub-hosted Ubuntu runners. These are mixed Core fixture workloads, not a production CDN capacity guarantee. Each stage uses the configured JMeter profile; the highest passing target requires p95 <= 100 ms, p99 <= 250 ms, errors <= 0.1%, and at least 95% of target throughput.

| Backend | Highest passing target RPS | Actual RPS at 600 target | p95 ms | p99 ms |
| --- | ---: | ---: | ---: | ---: |
| SQLite + FS | 300 | 251.4 | 3596 | 4469 |
| SQLite + S3 mock | 300 | 243.7 | 3707 | 4461 |
| PostgreSQL + FS | 450 | 390.1 | 2550 | 2919 |
| PostgreSQL + S3 mock | 900 | 599.8 | 42 | 93 |

Restart and applicable database/storage outage recovery checks passed for all four backends. Errors and timeouts during injected outages are reported separately from steady-state SLOs. Real S3 was not tested. The 1200 RPS target remains unconfirmed.

## Lock-order experiment

[Comparison run](https://github.com/Zubrium/core/actions/runs/50561719923) tested `5b00263`. Highest passing targets were no passing stage for SQLite + FS, 300 for SQLite + S3 mock, 100 for PostgreSQL + FS, and 300 for PostgreSQL + S3 mock. The experiment was reverted. Shared runner variability prevents attributing all differences to the lock order; the published release retains the earlier implementation.
