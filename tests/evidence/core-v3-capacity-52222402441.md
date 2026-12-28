# Capacity discovery 52222402441

[Run](https://github.com/Zubrium/core/actions/runs/52222402441), commit e5e912d. 
Shared GitHub Ubuntu runners, four logical CPUs. Balanced workload, 3 resource slots, 
12 database connections, 120 s per stage plus ramp. SLO p95 ≤ 100 ms, p99 ≤ 250 ms, 
errors ≤ 0.1%, achieved ≥ 95% of target. Each job exited nonzero when a stage 
failed. These are shared-runner observations, not physical capacity limits.

| Backend | Highest passing target RPS | First failing target RPS | Actual RPS | p95 ms | p99 ms | Errors | Violations |
|---|---:|---:|---:|---:|---:|---:|---|
| mariadb-fs | 100 | 300 | 255.6 | 911 | 1842 | 19.016% | p95_ms, p99_ms, error_rate, target_rps |
| mariadb-minio | 100 | 300 | 249.6 | 954 | 2056 | 25.635% | p95_ms, p99_ms, error_rate, target_rps |
| postgres-fs | 300 | 450 | 440.3 | 172 | 404 | 4.179% | p95_ms, p99_ms, error_rate |
| postgres-minio | 300 | 450 | 447.8 | 41 | 129 | 0.236% | error_rate |
| sqlite-fs | none | 100 | 98.2 | 39 | 446 | 0.000% | p99_ms |
| sqlite-minio | none | 100 | 98.1 | 32 | 493 | 0.000% | p99_ms |

SQLite did not pass the first tested 100 RPS stage. Lower targets must be
confirmed separately. No passing target establishes a dedicated-host limit.
Raw results were downloaded from the run artifacts for this report.
