# Local balanced load on SQLite/FS

Source `0f3486fb1fb2b842fbada304fea6d129788dcc05`. Synthetic
loopback HTTP workload, JMeter 5.6.3, Java 17, resource slots 24,
SQL connections 32, GOMAXPROCS and JVM active processors both 2.
SQLite and files were on the external SSD. The host was a shared Apple
M4, 10 CPU cores, 16 GiB RAM, macOS 27.2.1 arm64.

| Run | Target | Observed RPS | Samples | p50 / p95 / p99 ms | Errors | Runtime errors |
|---|---:|---:|---:|---|---:|---:|
| 15-minute peak | 50 | 50.0013 | 44,985 | 2 / 36 / 48 | 0 | 0 |
| 2-hour endurance | 40 | 40.0003 | 287,991 | 2 / 36 / 48 | 0 | 0 |

Both runs passed the 100 ms p95, 250 ms p99, 0.1% error and ±5%
throughput gates. Peak/endurance harness CPU averaged approximately
0.214/0.192 cores. Harness heap maxima were 5.33/5.47 MB. The process
sampler did not provide JMeter CPU/RSS on macOS.

Commands used the same private run directory for reports, JMeter and
temporary data, with a 4 GiB free-space reserve.

```sh
python3 tests/load/run.py --profile release-peak --target-rps 50 \
  --backend sqlite-fs --workload balanced --jmeter "$JMETER" --no-html \
  --max-requests 100000 --resource-slots 24 --db-connections 32 \
  --min-free-mib 4096 --report-root "$RUN/reports"
python3 tests/load/run.py --profile release-endurance --target-rps 50 \
  --backend sqlite-fs --workload balanced --jmeter "$JMETER" --no-html \
  --max-requests 400000 --resource-slots 24 --db-connections 32 \
  --min-free-mib 4096 --report-root "$RUN/reports"
```

[Metadata and raw-file hashes](core-v3-local-load/metadata.json),
[peak summary](core-v3-local-load/release-peak-summary.json),
[endurance summary](core-v3-local-load/release-endurance-summary.json).
Raw JTL and metrics were removed with the isolated run directory.
These are measured passing rates on this host. They do not establish the
maximum, other backends, independent failure domains or production capacity.
