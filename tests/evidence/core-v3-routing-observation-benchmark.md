# Routing observation microbenchmark

Apple M4, darwin/arm64. Three runs, 500 ms per run, Go benchmark CPU settings
1 and 4. Values are medians. Reproduce with
`python3 tests/bench-routing-observation.py`.

| Benchmark | CPU 1 ns/op | CPU 4 ns/op | B/op | allocs/op |
|---|---:|---:|---:|---:|
| In-memory snapshot, observer disabled | 21.34 | 6.039 | 0 | 0 |
| In-memory snapshot, atomic counter observer | 94.42 | 52.38 | 0 | 0 |
| Attempt recorder, parallel | 107.0 | 173.2 | 0 | 0 |

Before removing the per-call closure, the enabled snapshot allocated 64 bytes
per call. This benchmark uses an in-memory store and a counter observer. It
does not measure SQL, end-to-end p95/p99, physical attribution, or throughput
under a production workload. The shared recorder shows contention at four
workers and needs a workload-level comparison before production enablement.
