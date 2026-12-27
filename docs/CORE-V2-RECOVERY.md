# Core v2.0.1 acceptance

See [storage and ephemeral diagnostics](CORE-V2-DIAGNOSTICS.md) for admission, pool waits, plans and CAS outcomes.

Code under test [4135700](https://github.com/Zubrium/core/tree/4135700)
(`v2.0.1-rc.1`). Later runs add tests and instrumentation with identical
runtime code. CI jobs use disposable databases and object roots. No
participant data is involved. Links refer to separate GitHub-hosted runs.

## Coordinator regression

[Before](https://github.com/Zubrium/core/actions/runs/52057463144),
a short SQL disconnect could stop PostgreSQL/FS and MariaDB/FS workers
during claim. Both reported a fatal store error. This differs from the
earlier fixture lifetime bug. Neither result identifies the cause of the
historical SQLite incident. Transport loss now invalidates an uncertain
claim. A fresh claim checks fencing. Lease renewal remains bounded by the
last confirmed lease. Acknowledgement loss does not trigger a blind write.

[After](https://github.com/Zubrium/core/actions/runs/52058089925),
`gh workflow run real-storage.yml --ref main -f profile=recovery` passed
18/18 probes. Each backend saw a runtime restart and database interruption.
Each MinIO run also blocked object requests and delayed PUTs by 150 ms.
Each probe checked module data, file contents, replay ID and workflow progress.
The traffic columns include deliberate outages. Each PostgreSQL run logged
one invalidation listener disconnect. Coordinator fatal count was zero.

| Backend | Probes | Traffic errors / requests | Max sampled harness RSS MiB | Cleanup |
| --- | ---: | ---: | ---: | ---: |
| PostgreSQL FS | 2/2 | 1/8478 | 38.5 | 2/2 |
| PostgreSQL MinIO | 4/4 | 52/7989 | 41.9 | 4/4 |
| MariaDB FS | 2/2 | 0/7749 | 36.5 | 2/2 |
| MariaDB MinIO | 4/4 | 53/7335 | 40.3 | 4/4 |
| SQLite FS | 2/2 | 0/8537 | 42.3 | 0/0 |
| SQLite MinIO | 4/4 | 27/7926 | 45.1 | 2/2 |

## Independent checks

| Input and expected result | Evidence |
| --- | --- |
| Unit suite under race detector, unknown errors and lost leases remain terminal, uncertain writes deferred | `GOFLAGS=-race python3 tests/run.py unit --verbose` 229/229. Local E2E 42 passed, 39 skipped before adding the MariaDB session probe |
| Clean init, schema and migration checks, offline transfer | [Atlas](https://github.com/Zubrium/core/actions/runs/52072682766), [transfer](https://github.com/Zubrium/core/actions/runs/52072682763) |
| 100 pre-interval authentications, then two at the exact interval | 100 SELECTs, zero writes before the boundary, one UPDATE affecting one row across both boundary calls. Repository counters in [SQLite and PostgreSQL](https://github.com/Zubrium/core/actions/runs/52072682727) and [MariaDB](https://github.com/Zubrium/core/actions/runs/52072682766) |
| Forced PostgreSQL listener disconnect, invalidate after replacement PID and pg_notify | TestDisposableCoreV2FileGroupSetAndCacheAcceptance in [integration](https://github.com/Zubrium/core/actions/runs/52072682727) |
| CDN candidate, six durable storage combinations, provider routes, browser and crash recovery | [6/6 storage](https://github.com/Zubrium/cdn/actions/runs/52058647764), [2/2 provider pages and Lighthouse](https://github.com/Zubrium/cdn/actions/runs/52061418186), [34/34 browser checks and WEB-038](https://github.com/Zubrium/cdn/actions/runs/52061418322) |

## Equal-rate comparison

[Three pairs per backend](https://github.com/Zubrium/core/actions/runs/52058526607)
against v1.4.0-rc.6, mixed workload, 60 seconds each, 6/6 within 5%.
RPS rounded to two decimals matched the target for both versions.

| Backend | RPS | Baseline p95/p99 ms | Candidate p95/p99 ms |
| --- | ---: | ---: | ---: |
| PostgreSQL FS | 50 | 55.566/104.058 | 16.639/97.600 |
| PostgreSQL MinIO | 50 | 35.387/95.367 | 23.583/26.152 |
| MariaDB FS | 50 | 46.037/105.015 | 33.482/37.197 |
| MariaDB MinIO | 50 | 47.914/105.379 | 34.868/37.949 |
| SQLite FS | 10 | 42.892/108.797 | 14.805/15.869 |
| SQLite MinIO | 10 | 92.232/262.028 | 43.808/151.400 |

## Capacity

[Capacity sweep](https://github.com/Zubrium/core/actions/runs/52071083624)
stopped at the first 30-second window above 1% errors on each runner.
All six jobs failed the overloaded stage. Higher steps were not run.
Five seconds after traffic stopped all 24/24 seed record, seed file,
file replay and workflow checks passed without restart.

| Backend | Highest passing 120 s RPS | Aborted RPS |
| --- | ---: | ---: |
| PostgreSQL FS | 300 | 450 |
| PostgreSQL MinIO | 600 | 900 |
| MariaDB FS, MinIO | 100 | 300 |
| SQLite FS | 450 | 600 |
| SQLite MinIO | 300 | 450 |

SQLite MinIO also missed p99 at 100 during that sweep. Results vary by
runner and workload stage. The [high-rate peak](https://github.com/Zubrium/core/actions/runs/52072148636)
stopped early on PostgreSQL MinIO 600, SQLite FS 450 and SQLite MinIO 300.
These levels are not sustained capacity.

## Sustained profiles

Same SLO for all candidates. At least 95% of the target, at most 0.1% errors,
p95 ≤ 100 ms and p99 ≤ 250 ms. Each row is a passing pair of hosted jobs
at 100% and 80% of a tested target, not a guaranteed maximum. All listed
pairs had zero request errors and zero runtime errors. RSS is the range
of six successive median process RSS measurements over equal sample groups
in the two-hour run. The fixture shares the process with Core.

| Backend | 900 s RPS | p95/p99 ms | 7200 s RPS | p95/p99 ms | RSS MiB |
| --- | ---: | ---: | ---: | ---: | ---: |
| PostgreSQL FS | 299.97 | 12/13 | 240.00 | 21/31 | 41.1–42.2 |
| PostgreSQL MinIO | 299.96 | 13/16 | 239.99 | 40/80 | 44.1–45.5 |
| MariaDB FS | 100.00 | 39/60 | 80.00 | 27/32 | 37.0–37.1 |
| MariaDB MinIO | 99.98 | 38/61 | 80.00 | 42/60 | 40.1–40.6 |
| SQLite FS | 80.00 | 13/14 | 64.00 | 14/18 | 45.5–49.9 |
| SQLite MinIO | 79.86 | 13/16 | 63.99 | 20/26 | 48.2–52.7 |

The original [peak](https://github.com/Zubrium/core/actions/runs/52058523535)
passed 4/6, [endurance](https://github.com/Zubrium/core/actions/runs/52058520263)
5/6. Both SQLite peaks missed latency at 100. At 80 SQLite FS passed
and SQLite MinIO missed p99 by 1 ms. The [peak repeat](https://github.com/Zubrium/core/actions/runs/52061353622)
passed only SQLite MinIO. [Admission diagnostics](https://github.com/Zubrium/core/actions/runs/52063103321)
showed 1990 and 2031 interactive resource waits above 250 ms respectively
and none above 250 ms for critical work. These are operation counts,
not unique HTTP requests. Both jobs missed latency. The SQLite rows above
use [peak 80](https://github.com/Zubrium/core/actions/runs/52064861504)
and [endurance 64](https://github.com/Zubrium/core/actions/runs/52064864157).
The runner, database and storage contributions remain unresolved.

[High-rate endurance](https://github.com/Zubrium/core/actions/runs/52072152872)
aborted on all three runners. [Intermediate peaks](https://github.com/Zubrium/core/actions/runs/52073146773)
also failed on PostgreSQL MinIO 450 and SQLite FS 300. Their
[corresponding endurance](https://github.com/Zubrium/core/actions/runs/52073150554)
failed on PostgreSQL MinIO at 360 (112/10296 errors) and passed on
SQLite FS at 240 (0/1727580, p95/p99 73/173 ms). No higher complete
pair is established. Use `real-storage.yml` profiles `release-peak` and
`release-endurance` with the same targets JSON for each pair.

Release checks on fce4d7e include [Go](https://github.com/Zubrium/core/actions/runs/52084632542),
[integration](https://github.com/Zubrium/core/actions/runs/52084632628),
[real smoke](https://github.com/Zubrium/core/actions/runs/52084632582),
[separate FS/mock load](https://github.com/Zubrium/core/actions/runs/52084632568)
and [Atlas](https://github.com/Zubrium/core/actions/runs/52084632620).
Local commands also included `go test ./...`, `go vet ./...`, `go build ./...`,
`python3 tests/run.py lint` and `npm run docs:check` under docs.
Optional AWS S3 was not run.
