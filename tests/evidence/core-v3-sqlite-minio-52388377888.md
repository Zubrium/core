# SQLite/MinIO two-hour repeat

[GitHub Actions run 52388377888](https://github.com/Zubrium/core/actions/runs/52388377888), commit `72f12e54b0de3df7b334d4e55e22504fec65ea93`: isolated shared Linux runner, run ID `8facd047ef921a85`. This is evidence for that commit and workload, not a maximum-capacity or current-head certification.

| Measure | Result |
|---|---:|
| Target / observed RPS | 40 / 40.0003 |
| Duration | 7,199.318 s |
| Requests / errors | 287,975 / 0 |
| p50 / p95 / p99 | 2 / 14 / 18 ms |
| SLO violations | 0 |
| SQL pool waits | 0 |
| Coordinator runtime errors | 0 |
| SQLite commit operations / >250 ms / max | 432,933 / 3 / 387.99 ms |
| SQLite writer operations / >250 ms / max | 549,455 / 4 / 566.41 ms |
| Cleanup | 2/2 declared MinIO process and data removals reported |

The earlier independent run `52331171159` failed its p99 threshold; this later pass does not erase it or establish a cause for the difference. Physical failure zones and a dedicated capacity stand remain unverified.
