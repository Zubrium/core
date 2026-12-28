# Capacity run 52211971663

[GitHub Actions](https://github.com/Zubrium/core/actions/runs/52211971663), commit 03de7ab.
Shared Ubuntu runner, 4 logical CPUs, Balanced, 3 resource slots, 12 database connections.
Artifacts have seven-day retention. All four jobs failed the full capacity gate.

| Backend | Highest passing target RPS | Next failed target | Observed RPS | p95 ms | p99 ms | Errors |
|---|---:|---:|---:|---:|---:|---:|
| SQLite / FS | 100 | 300 | 299.1 | 102 | 225 | 0 |
| SQLite / S3 mock | 100 | 300 | 296.6 | 206 | 466 | 132 |
| PostgreSQL / FS | 100 | 300 | 290.5 | 449 | 1069 | 1291 |
| PostgreSQL / S3 mock | 300 | 450 | 434.0 | 221 | 812 | 410 |

These results include resource admission failures. They are not a physical
capacity limit. A follow-up profile explicitly configures 24 slots and 32
connections. Its results require a new run. The separate two-hour dedicated
host test and equal-resource v2 comparison remain outstanding.
