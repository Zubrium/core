# Core v3 distributed quota acceptance

Runtime `71fc528`. The subsequent `c371bbc` changes only the Python
comparison test. Runtime evidence below therefore applies to both revisions.

## Functional checks

| Check | Result | Evidence |
|---|---|---|
| Go, race unit and E2E, vet, build, lint | PASS | Local `go test ./...`, `go vet ./...`, `go build ./...`, `python3 tests/run.py lint`, `GOFLAGS=-race python3 tests/run.py unit`, `GOFLAGS=-race python3 tests/run.py e2e` |
| SQLite quota failure points | 6/6 | Grant and return after reserve, local write and final acknowledgement |
| PostgreSQL and MariaDB quota failure points | 12/12 | [Atlas CI](https://github.com/Zubrium/core/actions/runs/52451804324), race enabled, logs show all four tests executed |
| Concurrent quota, outage and delayed reclaim | PASS | `GOFLAGS=-race python3 tests/run.py e2e --run 'Test(SQLiteEventQuota|EventQuotaRejectsInvalidConfiguration|SQLiteEvent|EventDelivery)'` |
| Go CI | PASS | [Go](https://github.com/Zubrium/core/actions/runs/52455839087) |
| Server integration | PASS | [Integration](https://github.com/Zubrium/core/actions/runs/52455839122) |
| Atlas | PASS | [Atlas](https://github.com/Zubrium/core/actions/runs/52455839281) |
| Load harness | 17/17 | [Initial failure](https://github.com/Zubrium/core/actions/runs/52451804206) was a stale comparison test. [Corrected](https://github.com/Zubrium/core/actions/runs/52455839160). |
| Recovery | 6/6 | [Recovery](https://github.com/Zubrium/core/actions/runs/52455994318) |
| Paired v2 comparison | 6/6 | [Comparison](https://github.com/Zubrium/core/actions/runs/52451854801), 36 samples, three interleaved pairs per backend |

The full race suite preceded the final scheduling adjustment. The affected
event suite was rerun afterwards. Local server-only cases require the
disposable CI services.

## Peak load

[15-minute matrix](https://github.com/Zubrium/core/actions/runs/52451843353)
passed 6/6 on shared GitHub runners. All rows recorded zero errors.

| Backend | Target RPS | Actual RPS | p95 ms | p99 ms | Samples |
|---|---:|---:|---:|---:|---:|
| SQLite FS | 25 | 25.004 | 15 | 17 | 22479 |
| SQLite MinIO | 50 | 50.002 | 15 | 16 | 44950 |
| PostgreSQL FS | 250 | 249.991 | 7 | 11 | 224812 |
| PostgreSQL MinIO | 250 | 249.989 | 9 | 15 | 224819 |
| MariaDB FS | 75 | 75.000 | 23 | 28 | 67428 |
| MariaDB MinIO | 75 | 75.001 | 20 | 26 | 67451 |

## Paired comparison

Median p95 and p99 in milliseconds, old v2.0.1 to new v3. Each backend
passed on its first round. This tests offered rates, not maximum capacity.

| Backend | RPS | p95 old → new | p99 old → new |
|---|---:|---:|---:|
| SQLite FS | 25 | 16.899 → 14.347 | 17.848 → 15.416 |
| SQLite MinIO | 50 | 13.565 → 9.153 | 14.294 → 9.898 |
| PostgreSQL FS | 250 | 21.844 → 22.703 | 23.351 → 24.122 |
| PostgreSQL MinIO | 250 | 12.970 → 12.713 | 13.522 → 13.821 |
| MariaDB FS | 75 | 45.501 → 38.458 | 50.964 → 44.391 |
| MariaDB MinIO | 75 | 28.395 → 22.327 | 32.143 → 24.137 |

## Endurance

The [two-hour matrix](https://github.com/Zubrium/core/actions/runs/52451847209)
passed 5/6. SQLite MinIO at 40 RPS with three resource slots recorded 9 HTTP
503 responses, 39.988 RPS, p95 101 ms and p99 266 ms. The response log
identified resource queue timeouts. Admission counters increased by 13
interactive and 3 background rejections in the same interval. The cause of
the underlying stall remains unproven.

Separate 15-minute SQLite MinIO runs at 50 RPS passed with
[4 slots](https://github.com/Zubrium/core/actions/runs/52472132640)
(p95 13 ms, p99 15 ms) and
[5 slots](https://github.com/Zubrium/core/actions/runs/52472136755)
(p95 14 ms, p99 15 ms). Both recorded zero errors. The
[targeted two-hour repeat](https://github.com/Zubrium/core/actions/runs/52475059062)
with four slots passed at 40.000 RPS, p95 8 ms, p99 11 ms, 287976
samples and zero errors. The CI resource setting for SQLite MinIO is now
explicitly four slots.

A separate [smoke run](https://github.com/Zubrium/core/actions/runs/52475114219)
failed one of four backends after 18 PostgreSQL FS admission timeouts at
three slots. Restart and PostgreSQL outage replay passed. The smoke workflow
now uses the server profile's explicit eight-slot budget. The
[updated smoke matrix](https://github.com/Zubrium/core/actions/runs/52494761015)
passed 4/4. The underlying stall was not established by the available diagnostics.

Shared runners do not establish independent physical failure domains or
dedicated-host capacity.
