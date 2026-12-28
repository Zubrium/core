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
