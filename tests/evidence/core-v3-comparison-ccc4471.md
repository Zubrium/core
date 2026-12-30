# Candidate `ccc4471` repeat checks

## Comparison failure

[Paired comparison](https://github.com/Zubrium/core/actions/runs/52675668951)
passed 5/6 backends. PostgreSQL/MinIO exceeded the 5% latency tolerance in both
rounds. Each round used three 60-second pairs at 250 offered RPS on the same
hosted runner. Neither round reported errors or missed requests.

| Round | Version | RPS | p95 ms | p99 ms | SQL reads | CPU seconds |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | v2.0.1 | 249.997 | 15.088 | 17.013 | 134991 | 23.876 |
| 1 | candidate | 249.998 | 15.722 | 18.267 | 143545 | 25.002 |
| 2 | v2.0.1 | 249.997 | 14.797 | 16.891 | 135003 | 23.542 |
| 2 | candidate | 249.997 | 15.845 | 18.435 | 143558 | 25.090 |

These are medians, including CPU and SQL counts. The
[diagnostic run](https://github.com/Zubrium/core/actions/runs/52678831941)
collects caller symbols without SQL text or parameters. Diagnostic overhead
means it cannot replace the uninstrumented comparison.

At 15,000 operations, the diagnostic identified 4,284 calls to
`expirePendingWorkflows` on the candidate and none on v2. Each claim was
checking pending expiry inside its transaction even when the initial probe
found no expired workflow. The follow-up change uses the probe to skip that
work when there is no expiry; the claim predicates still exclude expired
work, and the next poll handles expiry that occurs after the probe. A shared
SQLite/PostgreSQL/MariaDB scenario covers mixed expired and ready work. The
latency effect remains subject to a fresh uninstrumented comparison.

## Failover failure

[Controlled failover](https://github.com/Zubrium/core/actions/runs/52676279907)
passed MariaDB and failed PostgreSQL. The script exited after the readiness
timeout without emitting the test log. The exact reason for the missing probe
was not recorded. The next run uses a package-scoped Go test, retains timeout
diagnostics in the log and terminates the owned process group on cleanup.
See the [repeat](https://github.com/Zubrium/core/actions/runs/52678835463).
