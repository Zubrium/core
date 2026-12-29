# Core v3 workload smoke

Local synthetic SQLite/FS, macOS arm64, 10 logical CPUs, Java 17, JMeter 5.6.3.
Each run used `--profile smoke --backend sqlite-fs --seconds 5 --users 4 --no-html`, 100 ms pacing. These are smoke observations, not capacity estimates.

| Workload | Run ID | Samples | RPS | p50 ms | p95 ms | p99 ms | Errors | Runtime errors |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| balanced | 91cd2ac19323d098 | 105 | 22.59 | 4 | 26 | 33 | 0 | 0 |
| read-heavy | 0eee2260260a47b4 | 105 | 22.96 | 3 | 18 | 46 | 0 | 0 |
| write-heavy | 522d468ee2a6db33 | 104 | 22.36 | 5 | 28 | 30 | 0 | 0 |
| cdn | e72cc239cb1d8985 | 106 | 22.74 | 4 | 25 | 32 | 0 | 0 |

All four isolated smoke runs completed. Scratch directories and loopback harnesses were stopped and removed by the runner. Full peak and endurance gates remain separate.

## GitHub-hosted SQLite/FS smoke on 2496bb7

Each run used the default smoke profile, three resource slots and twelve
database connections. These closed-loop smoke results do not establish
sustainable capacity. The smoke profile does not enforce the release SLO.

| Workload | Samples | RPS | p95 ms | p99 ms | Errors | Runtime errors | Evidence |
|---|---:|---:|---:|---:|---:|---:|---|
| Balanced | 2691 | 91.55 | 9 | 12 | 0 | 0 | [Run](https://github.com/Zubrium/core/actions/runs/52441805461) |
| Read-heavy | 2405 | 82.22 | 74 | 314 | 0 | 0 | [Run](https://github.com/Zubrium/core/actions/runs/52441809143) |
| Write-heavy | 2244 | 76.69 | 79 | 528 | 0 | 0 | [Run](https://github.com/Zubrium/core/actions/runs/52441812873) |
| CDN | 2596 | 89.28 | 18 | 44 | 0 | 0 | [Run](https://github.com/Zubrium/core/actions/runs/52441816629) |

Read-heavy and write-heavy p99 exceeded the 250 ms release threshold in
these closed-loop smoke runs. They require a separate offered-rate test to
establish a sustainable level.
