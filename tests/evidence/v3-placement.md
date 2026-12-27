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

## SQL placement catalog on 8753289 plus catalog changes

The pinned Atlas library validated all three history checksums. The schema projector generated all three dialects. This does not verify server schema drift or privileges.

- python3 tests/run.py unit passed (233 selected), lint and go build ./... exited 0.
- GOFLAGS=-race python3 tests/run.py e2e --verbose --run '^Test(TwoPhysicalSQLiteShards|SQLiteFilesystemRuntimeAcceptanceSurvivesRestart|ModuleDataModesSQLite|PlacementCatalogSQLite)$' passed 4/4. The two-shard test read the SQLite catalog on both starts. Concurrent moves against generation 1 produced one success and one conflict. Corrupt manifests were rejected.
- GOFLAGS=-race python3 tests/run.py unit --verbose --run '^TestOpenRejectsUnsupportedMigrationVersionAndChecksum$' passed 3/3 subcases including the old format marker. This test changes the marker on an isolated fresh database. It does not test offline transfer from an actual v2 deployment.
- Removed the run directory /tmp/zb-v3-8753289-catalog. No external servers used. Catalog CAS is not a data-plane write fence.

## Runtime directory on a061336 plus startup integration

The MariaDB load fixture used a fixed inventory of 22 tables. Run 52188045590 failed both MariaDB profiles. After replacing the constant with the verified Atlas inventory and schema seal, [run 52188508059](https://github.com/Zubrium/core/actions/runs/52188508059) passed 6/6 storage jobs. This result predates the runtime directory.

- GOFLAGS=-race python3 tests/run.py unit --verbose passed 233/233 after fixing a facade import. python3 tests/run.py lint and go build ./... exited 0.
- GOFLAGS=-race python3 tests/run.py e2e --verbose --run '^Test(RuntimeShardDirectory|TwoPhysicalSQLiteShards|PlacementCatalogSQLite|SQLiteFilesystemRuntimeAcceptanceSurvivesRestart|ModuleDataModesSQLite)$' passed 5/5 after fixing duplicate Close. Removed /tmp/zb-v3-a061336-runtime.
- TestRuntimeShardDirectory uses one Runtime, two files, the SQL catalog and Data().RegisterDataModule. Covers failed second open, incompatible descriptor, physical isolation, four concurrent shutdown calls and one repeated call, restart with reversed initial owners, refusal to bypass the catalog, missing file and unknown owner. TestTwoPhysicalSQLiteShards independently tests merged reads and an unavailable pool with an injected snapshot.
- Dynamic moves, replacement with a different valid database, inter-process fencing and multi-server pool startup remain unverified.

## Ownership move safety on 0ae0f22

The earlier catalog CAS test did not establish safe ownership transfer. Existing Runtime snapshots retain the original owner and write transactions do not check a local fencing generation. Changing the catalog alone could admit writes on the old shard after ownership changes. Move now returns ErrMoveUnavailable and leaves the map unchanged. `python3 tests/run.py e2e --run '^TestPlacementCatalogSQLite$'` passed on SQLite. Transactional fencing, data transfer, recovery and re-enabling moves remain outstanding.
