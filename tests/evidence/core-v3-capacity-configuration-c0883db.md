# Core v3 configuration and capacity acceptance

Runtime baseline `b2612f0`; configuration follow-up `c0883db` does not change the load operations. Load runner changes were in the working tree. Apple M4, 10 logical CPUs, 16 GiB RAM, macOS arm64. Internal APFS and external USB SSD have distinct filesystem device IDs 16777234 and 16777240. Shared host CPU and memory. No MultiNode or MultiZone proof.

## Balanced HTTP harness

Each calibration stage offers 300 operations/s for 60 s including ramp. Slots 6, pinned 4. Total connections 80 for multi-shard runs, 16 for single-shard; per-shard 16. Odd shards on external SSD, system database and even shards internal. Results include startup/ramp.

| Budget | Shards | Run | Successful/s | p50 ms | p95 ms | p99 ms | Errors/samples | Runtime errors |
|---|---:|---|---:|---:|---:|---:|---:|---:|
| total | 1 | `783855cab02c2e5a` | 299.9 | 1 | 23 | 57 | 0/17895 | 0 |
| total | 2 | `4f924f1e25c0489b` | 299.9 | 1 | 18 | 35 | 0/17904 | 0 |
| total | 4 | `c70fa02f3c10d6e7` | 188.9 | 1 | 53 | 4808 | 92/2705 | 1 |
| total | 8 | `083a39f48525e80f` | 299.9 | 1 | 22 | 55 | 0/17902 | 0 |
| per-shard | 1 | `1ea4acceef21ee9f` | 299.8 | 1 | 24 | 55 | 0/17910 | 0 |
| per-shard | 2 | `edc9af78fac09508` | 299.8 | 1 | 17 | 34 | 0/17903 | 0 |
| per-shard | 4 | `67df47450d7a50b8` | 299.7 | 1 | 25 | 57 | 0/17896 | 0 |
| per-shard | 8 | `8e9f095180bef95e` | 299.8 | 1 | 22 | 51 | 0/17903 | 0 |

7/8 stages passed. Fixed-total four-shard stage failed. The observed classified error was `Coordinator instance: instance heartbeat: deadline exceeded`. Queue timeouts and 503 responses followed. This establishes lease renewal failure under this load, not a proven permanent storage defect. Core must fail closed on lease loss. A separate repeat is required before claiming stable operation for this layout.

### Target attempts

| Target | Run | Elapsed s | Successful/s | p95 ms | p99 ms | Errors/samples | Outcome |
|---:|---|---:|---:|---:|---:|---:|---|
| 600 | `e680eedf4c042171` | 95.0 | 591.6 | 118 | 371 | 481/56683 | FAIL / stopped early |
| 600 | `e4f4fd79a3ee1b79` | 32.0 | 579.1 | 163 | 501 | 191/18711 | FAIL / stopped early |
| 480 | `fce05e0c622af744` | 29.8 | 449.4 | 223 | 1024 | 258/13647 | FAIL / stopped early |
| 480 | `da8ddc6043574814` | 43.3 | 448.0 | 187 | 1618 | 269/19663 | FAIL / stopped early |
| 300 | `940a904a17cdcf62` | 59.3 | 299.5 | 35 | 143 | 0/17770 | PASS 60 s only |

600/s for 900 s and 480/s for 7200 s were not achieved. The runner stopped overloaded stages on its error guard. The 300/s calibration is not a two-hour endurance result. SQLite writer waits, commit and filesystem sync dominated measured storage time. Durability settings were unchanged.

## Physical SQLite routing test

Run `75322dea03bbc17422c9c50db7b17aea`, 16 workers, 80% reads, 20% CAS writes, three alternating 10 s rounds per cell, GOMAXPROCS=2. Catalog remained internal. Direct routed operations, not HTTP. Final revisions checked for every worker and shard. All 18 cells passed. Latency is histogram upper bound.

| Budget | Layout | Median ops/s | Median p95 ms | Median p99 ms | Median CPU s | Overflow |
|---|---|---:|---:|---:|---:|---:|
| per-shard | a | 32696.86 | 2.4 | 2.7 | 18.60 | 0 |
| per-shard | ab | 28348.74 | 5.1 | 5.5 | 16.78 | 0 |
| per-shard | b | 21656.09 | 3.6 | 4.0 | 11.58 | 0 |
| total | a | 28135.95 | 2.4 | 2.8 | 15.07 | 0 |
| total | ab | 21596.63 | 5.2 | 7.6 | 12.57 | 0 |
| total | b | 21454.06 | 3.6 | 4.0 | 11.53 | 0 |

Run-owned directories on both devices were absent after cleanup. Log SHA-256 `61f9c3e9e6bb50d9552675e50741414edbd0bd39677e0c253dae42880e699c09`. No general scaling factor follows from these short runs.

## Commands

`python3 tests/run.py e2e --package ./infrastructure/db/repositories --run ^TestSQLitePhysicalShardScale$ --verbose` with fresh `CORE_QA_SHARD_RUN_ID`, two new named roots and `GOMAXPROCS=2`.

`python3 tests/load/run.py --profile calibration --calibration-rates 300 --workload balanced --backend sqlite-fs --resource-slots 6 --pinned-connections 4 --db-connections 80 --sqlite-shards N --sqlite-shard-budget total --sqlite-shard-root <private-external-root> --jmeter <pinned-jmeter> --no-html`. Single-shard omits shard options. Per-shard uses 16 connections. All run-scoped external directories were removed.

## Scope

No physical multi-node or multi-zone acceptance. PostgreSQL/MariaDB and MinIO require separate CI evidence. Real S3 requires an explicitly provisioned disposable bucket. See the current CI runs for the exact commit. No claim of 600/480 sustained capacity.

## Paired regression check

SQLite/FS, 200 offered operations/s, 20 s per sample, 3 alternating pairs, slots 6, pinned 4, connections 16. Baseline `b2612f046298f72084e6159f6b7fce3895c41cf8`, candidate `c0883dbc118a7b0e39629a50df6acd02b4fd39dc`. All 6 gates passed. Median successful throughput and latency are reported by the fixed-rate harness.

| Version | RPS | p95 ms | p99 ms |
|---|---:|---:|---:|
| old | 199.836 | 31.910 | 36.735 |
| new | 199.888 | 32.393 | 37.988 |

The first round passed the 5% tolerance. This comparison covers SQLite/FS at 200/s only.

`python3 tests/load/compare-real.py --baseline <full-baseline-sha> --baseline-v3 --backend sqlite-fs --rps 200 --seconds 20 --resource-slots 6 --pinned-connections 4 --db-connections 16 --jmeter <pinned-jmeter> --report-root <new-private-directory>`

## Four-shard repeat

Three additional 60-second fixed-total runs after the heartbeat failure passed
on the same host and budget. This does not erase the failed sample.

| Run | Successful/s | p95 ms | p99 ms | Errors/samples |
|---|---:|---:|---:|---:|
| b267065083cccc08 | 299.376 | 19 | 42 | 0/17859 |
| 79a1eb200f421f80 | 299.827 | 17 | 34 | 0/17900 |
| e1901ccae4652f9b | 299.886 | 16 | 29 | 0/17899 |

The run-owned external root was empty and removed after all three runs.
These runs do not establish the 15-minute or 2-hour targets.

## Configuration contract checks

Local checks passed: `go test ./...`, `go vet ./...`, `go build ./...`,
`go test -race ./application/configuration`, `python3 tests/run.py lint`,
`python3 tests/run.py unit`, `python3 tests/run.py e2e`, and
`npx --yes @fission-ai/openspec@2.5.0 validate --all --strict --no-interactive`
(15/15). The SQLite/FS mTLS integration test
`TestConfigurationControlPlaneSQLite/CricoClient` passed using a binary
built from the staged-only Crico snapshot. The reusable contract suite covers
registration and storage, revocation, and revision conflict. The diagnostic
regression checks reject paths outside the registered schema.
