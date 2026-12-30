# Local paired v2/v3 comparison

Base runtime `8da64f4`, baseline `v2.0.1` (`2b7a425`).
The current test harness changes were present in the checkout. The
SQLite/FS direct-capability workload used the same deterministic mixed
sequence, 50 offered operations/s, 10 s per sample, three alternating
pairs per round and two rounds. Both versions used 24 resource slots and
32 database connections. V3 used two pinned connections; v2 has no
separate pinned lane. The host was a shared Apple M4 with the external
SSD, GOMAXPROCS 2.

| Round | Version | Median ops/s | Median p95 ms | Median p99 ms |
|---|---|---:|---:|---:|
| 1 | v2 | 49.9965 | 58.279 | 73.911 |
| 1 | v3 | 49.9948 | 47.933 | 198.793 |
| 2 | v2 | 49.9993 | 60.014 | 74.030 |
| 2 | v3 | 49.9975 | 49.020 | 246.808 |

**FAIL** for p99 in both rounds under the 5% regression rule. The
comparison does not establish a causal bottleneck. A short mixed run has
relatively few samples per operation and the shared host adds variance.
The throughput and p95 measurements alone do not satisfy the gate.

```sh
python3 tests/load/compare-real.py --backend sqlite-fs --rps 50 --seconds 10 \
  --resource-slots 24 --db-connections 32 --pinned-connections 2 \
  --atlas "$ATLAS" --jmeter "$JMETER" --minio-binary "$MINIO" \
  --report-root "$RUN/paired-comparison"
```

The run included the harness's explicit budgets and repeated comparison.
The original summary SHA-256 was
`731f803fd52c9e34b73de20ed2547cc479815bca5cfc5662b7795fb831c9eacc`.
Raw output was removed with the isolated run. The separate HTTP/JMeter
measurements do not replace this direct comparison.
