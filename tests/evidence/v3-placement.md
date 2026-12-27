# Core v3 logical placement

| Revision | Check | Result |
|---|---|---|
| 5563751 | python3 tests/run.py unit | 231 entries, exit 0 |
| 5563751 | python3 tests/run.py lint and go build ./... | Both exit 0 |
| 5563751 | GOFLAGS=-race python3 tests/run.py e2e --verbose --run '^Test(SQLiteFilesystemRuntimeAcceptanceSurvivesRestart\|ModuleDataModesSQLite)$' | 2/2 SQLite + FS, disposable roots removed |
| 5563751 | [Real storage matrix](https://github.com/Zubrium/core/actions/runs/52186608784) | 6/6 jobs, PostgreSQL, MariaDB and SQLite with FS and MinIO |
| 1427dee | GOFLAGS=-race python3 tests/run.py unit --verbose | 231/231 top-level PASS, no skips |
| 1427dee | python3 tests/load/test_compare.py | 4/4 |
| 1427dee | compare-real.py prepare_baseline and build | v2.0.1 and working tree benchmark and init binaries built, no throughput measurement |

TestPlacementVectors checks stable IDs for Hash, Affinity and Striped and rejects invalid settings. TestBatchPlacementBeforeRepository checks missing placement, descriptor mutation isolation, zero calls for a mixed batch and one call for a local batch.

These results cover logical partition selection and the existing single-database runtime. They do not prove physical sharding, schema v3, cross-shard recovery, real S3, or CDN compatibility. No release candidate was created.

## Physical repository snapshot on a67b021 plus routing changes

- GOFLAGS=-race python3 tests/run.py unit --verbose passed 233/233 top-level tests. After tightening the partition vector assertion, both affected snapshot tests passed again.
- python3 tests/run.py lint and go build ./... exited 0.
- GOFLAGS=-race python3 tests/run.py e2e --verbose --run '^TestTwoPhysicalSQLiteShards$' passed 1/1. The test bound 4096 partitions to two SQLite repositories in separate disposable runtimes. Checked exclusive placement of a and b, restart, pages ab and cd, continued lookup of a and rejection of an incomplete page after closing the right runtime. The temporary root /tmp/zb-v3-a67b021-shards was removed.
- This test injects an immutable ownership snapshot at the application boundary. It does not exercise production catalog loading, fencing, rebalancing or dynamic pool lifecycle.
