# Durable continuation of partition migration

The original implementation failed on the second continuation with
`coordinator workflow limit exceeded` when the configured task limit was 2.
The local SQLite regression uses a separate catalog and two shard files. Eight
records require more than two one-row steps. The fixed implementation completed
the migration with one workflow task and preserved all eight revisions.

The race-enabled test also rejected an expired lease, recovered after its
checkpoint, rejected replay of a committed continuation, rejected a continuation
with a result, rejected the transition for a non-Core task, and kept a cancelled
migration cancelled. Disposable SQLite paths were created under `t.TempDir` and
removed by the Go test harness.

Command `GOFLAGS=-race python3 tests/run.py e2e --verbose --run '^TestSQLiteMigrationContinuesBeyondWorkflowTaskLimit$'` passed locally. PostgreSQL and MariaDB cases are configured in CI and are pending fresh results.

The first implementation passed the repository-level test but was rejected by
the actual worker's result validator. `TestSQLiteShardMigrationCoordinatorAcceptance`
reproduced that failure. After aligning worker and repository validation, the
same test passed with `GOFLAGS=-race` and a workflow task limit of two.
`TestPartitionContinuationValidation` covers the reserved operation and rejects
invalid payload combinations and unrelated tasks.

[CI run 52337799802](https://github.com/Zubrium/core/actions/runs/52337799802)
passed the repository-level continuation scenario on PostgreSQL and MariaDB,
as well as the six shard migration and cleanup cases. The later SQLite test
also closes and reopens all three pools after the first checkpoint, registers a
new Coordinator instance and recovers the original workflow on replay. That
local race-enabled check passed. [CI run 52338880036](https://github.com/Zubrium/core/actions/runs/52338880036)
passed the pool-reopen case on both PostgreSQL and MariaDB under the race
detector. Pool reopening simulates loss of the host process; it does not kill a
separate process.
