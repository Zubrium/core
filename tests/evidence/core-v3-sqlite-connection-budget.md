# SQLite FS connection budget diagnostics

Core runtime `e0e9963`, one SQLite shard, Balanced workload, 24 SQL slots, 600 offered operations/s. GitHub-hosted runners are shared. Diagnostic runs last 60 s and include profiling overhead; they are observations, not release acceptance.

| Pinned / SQL connections | Success RPS | Errors | Missed | p95 ms | p99 ms | Pinned rejections | Evidence |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 4 / 32 | 566.15 | 111 | 2028 | 23.63 | 1102.88 | 84 | [Diagnostic](https://github.com/Zubrium/core/actions/runs/53287253341) |
| 16 / 48 | 598.92 | 0 | 65 | 39.71 | 313.18 | 0 | [Diagnostic](https://github.com/Zubrium/core/actions/runs/53287563082) |
| 24 / 64 | 582.18 | 91 | 1069 | 115.64 | 671.21 | 0 | [Diagnostic](https://github.com/Zubrium/core/actions/runs/53288180306) |

The 4-connection run observed rejection in the pinned admission lane. Increasing the budget to 16 improved this sample but did not meet the p99 target. The 24-connection sample had no pinned rejections but still missed the SLO. No production defaults were changed.

The uninstrumented [original release run](https://github.com/Zubrium/core/actions/runs/53254423924) passed 3/4 backend peak/endurance combinations; SQLite FS failed peak with 245 errors. Full SQLite FS retries with explicit budgets are [16 / 48](https://github.com/Zubrium/core/actions/runs/53288430853) and [24 / 64](https://github.com/Zubrium/core/actions/runs/53288367279). Their results must be evaluated separately.
