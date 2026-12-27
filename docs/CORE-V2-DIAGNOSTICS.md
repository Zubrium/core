# Core v2 storage diagnostics

These test overlays leave the v2.0.1 runtime sources unchanged. Each job
uses its own hosted runner. Compare the [release measurements](CORE-V2-RECOVERY.md)
for uninstrumented endurance and the paired v1 baseline.

## SQLite service and admission

[100 RPS](https://github.com/Zubrium/core/actions/runs/52088167865)
and [300 RPS](https://github.com/Zubrium/core/actions/runs/52090013221)
used the release-peak profile on 5501f81 with sqlite_timing=true.
To repeat with the additional pool probes on 4a9f3c4, set the target
for both backends to 100 or 300.

```sh
gh workflow run real-storage.yml --ref main -f profile=release-peak \
  -f storage_timing=true -f backends='["sqlite-fs","sqlite-minio"]' \
  -f targets='{"sqlite-minio":100,"sqlite-fs":100}'
```

| Storage | Offered | RPS | Errors / requests | p95 / p99 ms | 15 min |
| --- | ---: | ---: | ---: | ---: | --- |
| FS | 100 | 99.904 | 0 / 89832 | 14 / 17 | pass |
| MinIO | 100 | 99.723 | 0 / 89682 | 14 / 21 | pass |
| FS | 300 | 286.90 | 555 / 8562 | 89 / 966 | early stop, HTTP 503 |
| MinIO | 300 | 299.97 | 0 / 269772 | 23 / 43 | pass |

| Storage and RPS | Writer wait max ms | Commit max ms | File sync max ms | PUT max ms | Interactive rejections |
| --- | ---: | ---: | ---: | ---: | ---: |
| FS 100 | 213.27 | 211.38 | 127.42 | 137.52 | 0 |
| MinIO 100 | 244.63 | 173.27 | n/a | 130.74 | 0 |
| FS 300 | 271.29 | 148.27 | 149.67 | 159.59 | 558 |
| MinIO 300 | 15.40 | 5.60 | n/a | 13.52 | 0 |

At FS 300 all five two-second sampling windows with interactive rejections
also recorded a writer wait and commit above 100 ms. Critical and background
rejections were zero. Several admissions can belong to one request.
Nested durations cannot be summed. Sync measures elapsed time at the
filesystem API. These correlations do not isolate physical disk, scheduler
or host effects. The earlier MinIO 80 RPS two-hour p99 of 251 ms still
exceeds the 250 ms threshold. The verified SQLite pair remains 80/64.

## Pools and query plans

[Instrumented smoke](https://github.com/Zubrium/core/actions/runs/52092135222)
used the same command with profile=smoke and no targets or backend filter.
6/6 completed with zero request errors, matching cleanup counts, no expired
leases at sampling points and zero database/sql pool waits. The pgx
empty-pool counter is separate. Neither pgx run had canceled acquisitions.
This short profile cannot rule out pool contention at saturation.

| Backend | Samples | Max observed ready age ms | pgx empty / acquires |
| --- | ---: | ---: | ---: |
| MariaDB FS | 2353 | 15.760 | n/a |
| MariaDB MinIO | 2388 | 14.912 | n/a |
| PostgreSQL FS | 2477 | 2.000 | 4 / 15857 |
| PostgreSQL MinIO | 2650 | 3.717 | 3 / 16646 |
| SQLite FS | 2657 | 0 | n/a |
| SQLite MinIO | 2259 | 87.024 | n/a |

[Atlas plans](https://github.com/Zubrium/core/actions/runs/52092135895)
passed 6/6 scoped lookup and keyset page checks on 1,000 records, page
size 50. PostgreSQL used records_pkey index and index-only scans, MariaDB
PRIMARY const/range, SQLite autoindex SEARCH and covering index. SQLite
WAL, busy timeout and checkpoint checks passed.

## Ephemeral contention

[Workload](https://github.com/Zubrium/core/actions/runs/52092815956)
on c8d5099 via `gh workflow run ephemeral-workload.yml --ref main`.
All 48 combinations passed with zero unexpected errors. Clients 1, 10,
100 and 1,000 each issue 32 attempts on 1,000, 10,000 or 100,000 records
of 1 KiB. Distributed keys span up to 100 scopes. A hot run uses one key.

| Operation | Attempts | Successes | CAS conflicts | Highest cell p99 ms |
| --- | ---: | ---: | ---: | ---: |
| Get distributed | 106656 | 106656 | 0 | 12.649 |
| Get hot | 106656 | 106656 | 0 | 19.612 |
| Put distributed | 106656 | 94222 | 12434 | 49.235 |
| Put hot | 106656 | 68733 | 37923 | 42.287 |

Put latency includes conflicted attempts and excludes the preceding revision
read. Wall time includes that read. Only successful mutations count toward
successful writes per second. The in-memory microbenchmark has no SQL client.
The separate pressure test passed 1/1 at a 1,001-record limit. After 100 ms
all 1,000 short-lived keys were inaccessible, another write succeeded and
the active key remained readable.
