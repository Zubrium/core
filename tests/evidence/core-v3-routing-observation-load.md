# Routing observation load comparison

Run 2026-12-29 UTC, base a831457 plus the test in this change.
Apple M4, 10 logical CPUs, 16 GiB RAM, macOS arm64, Go 1.26.4.
This is a local short comparison, not a dedicated-host capacity result.

```sh
CORE_ROUTING_LOAD_CONFIRM=disposable python3 tests/run.py e2e --run '^TestRoutingObservationLoad$' --verbose
```

The test creates and closes a fresh SQLite runtime and filesystem store in
`t.TempDir()` for each run. One persistent partition, four concurrent readers,
100 warm-up reads, then three seconds of closed-loop reads per run. Three
pairs alternate execution order. The enabled run checks a completed recorder
bucket for attributed observations. All requests use the same seeded record.
No external database or storage is accessed.

| Round | Recorder | Reads | RPS | p95 upper µs | p99 upper µs | CPU s | Heap bytes | Errors |
|---:|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | off | 17551 | 5849.47 | 879 | 948 | 7.353 | 3992104 | 0 |
| 1 | on | 17221 | 5739.62 | 886 | 965 | 7.342 | 4534040 | 0 |
| 2 | off | 17251 | 5749.69 | 883 | 943 | 7.344 | 4284856 | 0 |
| 2 | on | 17248 | 5748.26 | 883 | 951 | 7.344 | 3640840 | 0 |
| 3 | off | 17218 | 5738.71 | 884 | 949 | 7.327 | 5017184 | 0 |
| 3 | on | 17008 | 5668.23 | 891 | 993 | 7.312 | 2860472 | 0 |

| Median | Off | On | Change |
|---|---:|---:|---:|
| RPS | 5749.69 | 5739.62 | −0.18% |
| p95 upper µs | 883 | 886 | +0.34% |
| p99 upper µs | 948 | 965 | +1.79% |
| CPU seconds | 7.344 | 7.342 | −0.03% |

CPU is process user plus system time from getrusage. Heap bytes are one Go
heap allocation snapshot after each run, not peak RSS. Percentiles use
per-worker histograms with 1 µs buckets through 4096 µs and 1 ms buckets
thereafter. All six runs had zero histogram overflow. The three-second
samples do not establish the 5% regression gate, physical resource attribution,
or the impact on other workloads, dialects or multi-node deployments.
