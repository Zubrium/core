# Confirmed local Balanced load

Commit `8da64f4`. SQLite/FS on the external SSD, shared Apple M4 host,
10 logical CPUs and 16 GiB RAM. GOMAXPROCS and JVM active processors were 2.
JMeter 5.6.3, Java 17, 24 resource slots and 32 database connections.

| Phase | Target RPS | Measured seconds | Samples | Successful RPS | p50 / p95 / p99 ms | Errors | Runtime errors |
|---|---:|---:|---:|---:|---:|---:|---:|
| Peak | 325 | 899.675 | 292329 | 324.9273 | 4 / 53 / 148 | 0 | 0 |
| Endurance | 260 | 7199.701 | 1871692 | 259.9680 | 2 / 53 / 118 | 0 | 0 |

Both existing release-profile gates passed. The measured intervals are JMeter
sample intervals, excluding ramp. These are shared-host results and do not
establish the proposed 600/480 RPS targets or independent physical capacity.

```sh
python3 tests/load/run.py --profile release-peak --target-rps 325 \
  --backend sqlite-fs --workload balanced --jmeter "$JMETER" --no-html \
  --max-requests 1000000 --resource-slots 24 --db-connections 32 \
  --min-free-mib 4096 --report-root "$RUN/reports"
python3 tests/load/run.py --profile release-endurance --target-rps 325 \
  --backend sqlite-fs --workload balanced --jmeter "$JMETER" --no-html \
  --max-requests 3000000 --resource-slots 24 --db-connections 32 \
  --min-free-mib 4096 --report-root "$RUN/reports"
```

[Run metadata and raw-file hashes](core-v3-confirmed-load/metadata.json),
[peak summary](core-v3-confirmed-load/peak-summary.json),
[endurance summary](core-v3-confirmed-load/endurance-summary.json).
Raw samples and metrics are removed with the isolated run directory.
