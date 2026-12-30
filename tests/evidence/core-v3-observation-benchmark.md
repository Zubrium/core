# Routing observation microbenchmarks

On a shared Apple M4, Darwin arm64, `GOMAXPROCS=4`, the command
`python3 tests/bench-routing-observation.py` ran each case three times at
`-cpu=1,4`, with 500 ms per repetition. Values are median ns/op.

| Benchmark | 1 CPU | 4 CPUs | Allocations/op |
|---|---:|---:|---:|
| Snapshot, observer disabled | 19.35 | 5.459 | 0 |
| Snapshot, atomic test observer | 84.30 | 31.90 | 0 |
| Actual attempt recorder | 97.87 | 186.8 | 0 |

The initial run failed to build routing because its overlay omitted
`listProbe`. The corrected runner uses the standard test overlay. Both
packages then passed. These synthetic microbenchmarks do not measure service
RPS or establish the overhead of the recorder on a production workload.
