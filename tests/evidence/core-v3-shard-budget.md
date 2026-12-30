# SQLite shard budget experiment

Base commit `8da64f4`. Test source SHA-256 `b664ba57575769298da903f1251dba3eea75dbb5e7d91e753a0a01e52df0b9c2`. Shared Apple M4, GOMAXPROCS 2, external SSD. All shard files and the catalog share one physical device. These are direct routed operations, not HTTP requests or independently provisioned physical shards.

Each cell is three 10-second runs, 16 workers, 80% reads and 20% CAS writes, with separate keys per worker and shard. Round 2 reverses shard order. Final revisions were checked. The total budget is 32 shard connections; the per-shard budget is 4 connections per shard. The catalog has 4 additional connections in both modes. Latency values are histogram upper bounds.

| Budget | Shards | Median ops/s | Min–max ops/s | Median p95 upper ms | Median p99 upper ms | Median CPU s / 10 s | Errors |
|---|---:|---:|---:|---:|---:|---:|---:|
| total | 1 | 8771.2 | 8755.1–8788.4 | 8.7 | 9.1 | 17.727 | 0 |
| total | 2 | 8403.1 | 8247.2–9375.8 | 12.3 | 15.3 | 17.846 | 0 |
| total | 4 | 9215.2 | 8808.8–9406.9 | 11.4 | 22.2 | 19.301 | 0 |
| total | 8 | 9171.8 | 8998.0–9303.4 | 9.6 | 26.3 | 19.094 | 0 |
| total | 16 | 8641.1 | 8456.5–8722.4 | 9.2 | 26.0 | 17.624 | 0 |
| total | 32 | 9411.8 | 8507.3–9504.2 | 8.6 | 19.8 | 18.982 | 0 |
| per-shard | 1 | 8488.8 | 7539.3–8654.6 | 9.0 | 9.4 | 17.534 | 0 |
| per-shard | 2 | 8829.0 | 7917.3–8836.3 | 12.9 | 16.0 | 19.544 | 0 |
| per-shard | 4 | 8824.5 | 7755.8–8954.7 | 11.9 | 24.6 | 19.236 | 0 |
| per-shard | 8 | 8500.4 | 7933.7–8958.4 | 10.2 | 30.8 | 18.430 | 0 |
| per-shard | 16 | 8551.8 | 8532.0–8554.4 | 9.6 | 35.0 | 18.361 | 0 |
| per-shard | 32 | 8647.5 | 8383.9–8723.4 | 8.5 | 35.2 | 18.413 | 0 |

Commands used `python3 tests/run.py e2e --package ./infrastructure/db/repositories --run ^TestSQLiteShardScale$ --verbose` with a fresh `CORE_QA_SCALE_RUN_ID` and `CORE_QA_SCALE_BUDGET=total` or `per-shard`. Temporary databases were removed by the test. Both runs passed 18/18 cells. Raw logs are not retained after the isolated run; SHA-256 below identifies them.

- total log SHA-256 `1752980e58e53d6f3aeea5e3db1fbdad3ac659733e7d96ce0e0f16d2eb239866`
- per-shard log SHA-256 `63649ae4a617435d2e8fb99a2ce227ac330de9c9c1de0523207b9af85fd9c8fa`

This experiment does not cover hot-group or hot-key traffic, separate disks, or a full runtime. It cannot prove the proposed physical scaling gate.
