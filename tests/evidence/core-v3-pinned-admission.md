# Core v3 pinned SQL admission acceptance

Runtime commit `60180d163a5e023c10480777eeefb48c0d35eed4` contains the
pinned admission and recovery fixes. `ec3caf5` changes only OpenSpec files.
The focused SQLite/MinIO repeat ran at `ec3caf5`; its runtime is identical.

## Commands

```sh
go test ./...
go vet ./...
go build ./...
python3 tests/run.py lint
GOFLAGS=-race python3 tests/run.py unit
GOFLAGS=-race python3 tests/run.py e2e
npx --yes @fission-ai/openspec@2.5.0 validate --all --strict --no-interactive
```

The storage workflows used `release-peak`, `release-endurance` and `recovery`.
Peak targets were SQLite/FS 25, SQLite/MinIO 50, PostgreSQL 250 and MariaDB 75
RPS. Endurance used 80% of these targets. Comparison used 60-second samples;
the failed SQLite/MinIO baseline was also tested with 180-second samples.

## Checks

| Check | Result | Evidence |
|---|---|---|
| `go test ./...`, `go vet ./...`, `go build ./...` | PASS | Local exit 0 |
| `python3 tests/run.py lint` | PASS | Local exit 0 |
| `GOFLAGS=-race python3 tests/run.py unit` | PASS | Local exit 0 |
| `GOFLAGS=-race python3 tests/run.py e2e` | PASS | Local exit 0 |
| OpenSpec strict | 12/12 | [OpenSpec](https://github.com/Zubrium/core/actions/runs/52702157382) |
| Go CI | PASS | [Go](https://github.com/Zubrium/core/actions/runs/52702157305) |
| Server integration | PASS | [Integration](https://github.com/Zubrium/core/actions/runs/52702157374) |
| Atlas | PASS | [Atlas](https://github.com/Zubrium/core/actions/runs/52702157433) |
| SQL failover | PASS | [Failover](https://github.com/Zubrium/core/actions/runs/52699230084) |
| Offline transfer | PASS | [Transfer](https://github.com/Zubrium/core/actions/runs/52699230080) |
| Storage smoke | 6/6 | [Smoke](https://github.com/Zubrium/core/actions/runs/52699230110) |
| Recovery | 6/6 | [Recovery](https://github.com/Zubrium/core/actions/runs/52699261903) |
| Peak, 15 minutes | 6/6 | [Peak](https://github.com/Zubrium/core/actions/runs/52699252856) |
| Endurance, 2 hours | 6/6 | [Endurance](https://github.com/Zubrium/core/actions/runs/52699257307) |
| Paired comparison | 5/6 + 1/1 repeat | [Initial](https://github.com/Zubrium/core/actions/runs/52699266293), [repeat](https://github.com/Zubrium/core/actions/runs/52707436278) |

The first integration run failed when recovery competed with an active staged
upload for the last pinned connection. Recovery now defers the remaining batch
on admission overload. The subsequent server integration passed. Regression
tests cover pinned exhaustion, cancellation, shutdown, physical acquisition
failure, independent SQL progress and advisory lock contention.

## Load on shared GitHub runners

| Backend | Peak target RPS | Peak p95/p99 ms | Endurance target RPS | Endurance p95/p99 ms | Endurance errors |
|---|---:|---:|---:|---:|---:|
| SQLite/FS | 25 | 8/9 | 20 | 13/15 | 0 |
| SQLite/MinIO | 50 | 9/10 | 40 | 13/16 | 0 |
| PostgreSQL/FS | 250 | 18/30 | 200 | 9/16 | 0 |
| PostgreSQL/MinIO | 250 | 9/16 | 200 | 12/26 | 0 |
| MariaDB/FS | 75 | 24/65 | 60 | 18/22 | 0 |
| MariaDB/MinIO | 75 | 26/36 | 60 | 32/47 | 0 |

All twelve cleanup reports matched their expected counts. These rates are
passing targets on shared runners, not measured system maxima. Recovery
fault-phase traffic is observational. The PostgreSQL listener disconnects
observed during the injected outage are not fatal Coordinator events.

## Paired v2.0.1 comparison

Three interleaved pairs per round, equal offered rates. Medians in milliseconds.
The PostgreSQL/MinIO round was repeated after exceeding the 5% tolerance.

| Backend | v2/v3 p95 | v2/v3 p99 |
|---|---:|---:|
| SQLite/FS | 16.639/11.723 | 158.095/25.658 |
| SQLite/MinIO | 12.913/7.351 | 13.789/8.086 |
| PostgreSQL/FS | 20.875/21.744 | 22.419/23.522 |
| PostgreSQL/MinIO | 13.263/13.140 | 14.132/14.393 |
| MariaDB/FS | 26.238/21.336 | 28.413/24.380 |
| MariaDB/MinIO | 28.879/24.662 | 33.729/27.525 |

SQLite/MinIO's first v2 sample failed with 36 errors in 3,000 requests. A
180-second repeat had 52 errors in 9,000 requests [repeat failure](https://github.com/Zubrium/core/actions/runs/52701828365).
[Diagnostic profiling](https://github.com/Zubrium/core/actions/runs/52705116673)
recorded zero errors in both versions, 18.138/10.706 CPU seconds and
140.318/14.738 ms p95. The cause of the earlier baseline failures is not
established. The uninstrumented 60-second paired repeat passed.

Physical MultiDisk/MultiNode and trusted physical measurement acceptance remain
open. MultiZone was explicitly deferred. No RC or stable release is authorized
by these CI results alone.
