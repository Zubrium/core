# SQLite RETURNING comparison

Base: `c466ccfeb427e9e1ac97c13307b81a2e4c876c6b`. Two isolated local
clones on the QA disk; the candidate only changed SQLite's
`SupportsModuleDataReturning` capability to true. No runtime change was
promoted. The existing query path avoids a read after each successful write.

Command: `MODULE_DATA_BENCH=1 MODULE_DATA_BENCH_BACKEND=sqlite
MODULE_DATA_BENCH_ONLY=persistent go test -count=1 -tags=core_test_sources
-overlay=<clone-specific-overlay> -v -run '^TestModuleDataPerformanceComparison$'
./presentation/lib/handlers`.

| Run | Baseline ops/s | RETURNING ops/s |
| --- | ---: | ---: |
| 1 | 12,212.22 | 12,215.80 |
| 2 | 12,254.12 | 12,312.83 |
| 3 | 12,328.94 | 12,076.46 |
| Mean | 12,265.09 | 12,201.70 |

Each run: 5 s, four workers, 16 keys, concurrent Get/CAS Put, SQLite/FS.
All six runs had zero errors; CAS conflicts were expected. Candidate mean
throughput was 0.52% lower, within noise and below the 5% decision threshold.
Candidate p99 was 0.840–1.017 ms; baseline 0.853–0.873 ms. This short local
experiment does not measure CDN HTTP throughput or establish a cause for
Forms 503 responses. Keep the existing SQLite path.
