# Bounded calibration on shared Apple M4

Source `503b119`. SQLite/FS on the external SSD, GOMAXPROCS 2, JVM
active processors 2, resource slots 24, SQL connections 32. Each stage
ran for 60 seconds with a 10-second ramp unless the error guard stopped it.

| Workload | Last passing target | Observed RPS | p95 / p99 ms | First failing target | p95 / p99 ms | Errors |
|---|---:|---:|---|---:|---|---:|
| Balanced | 300 | 299.3 | 49 / 124 | 450 | 582 / 2375 | 112 |
| Read-heavy | 600 | 599.0 | 35 / 91 | 900 | 53 / 1208 | 156 |
| Write-heavy | 300 | 299.0 | 55 / 137 | 450 | 94 / 2853 | 147 |
| CDN | 200 | 199.5 | 53 / 115 | 300 | 499 / 1673 | 0 |

All four first failing stages exceeded an SLO. Write-heavy also triggered
the rolling error guard. The nonzero exits were expected calibration failures.
No Core runtime errors were reported. The highest passing stage is a candidate,
not a demonstrated maximum.

```sh
for workload in balanced read-heavy write-heavy cdn; do
  python3 tests/load/run.py --profile calibration --workload "$workload" \
    --backend sqlite-fs --jmeter "$JMETER" --no-html --max-requests 500000 \
    --resource-slots 24 --db-connections 32 --min-free-mib 4096 \
    --report-root "$RUN/reports"
done
```

[Run metadata and raw-file hashes](core-v3-calibration/metadata.json) and
the per-workload summaries are retained. The isolated raw JTL and metrics
were removed after hashing. These tests do not establish dedicated-host
capacity or results for other backends.
