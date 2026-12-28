# Partition fencing and image replay

| Check | Result |
|---|---|
| SQLite: TestSQLitePartitionJournalRecovery | PASS |
| SQLite: TestSQLitePartitionFenceTransitions | PASS |
| SQLite: TestSQLiteFencedRepositoryCaptureAndRejection | PASS |
| SQLite: TestSQLitePartitionImagePreservesRevision | PASS |
| PostgreSQL 16, restricted runtime role: TestPostgresPartitionImageRestrictedRuntime | PASS |
| MariaDB 11.4, restricted runtime role: TestMariaPartitionImageRestrictedRuntime | PASS |
| `python3 tests/run.py unit` | exit 0, 239 entries |
| `python3 tests/run.py e2e` | exit 0, 91 entries including environment-dependent skips |
| `python3 tests/run.py lint` | exit 0 |
| `go test ./...`, `go vet ./...`, `go build ./...` | exit 0 |

Server tests used fresh containers and tmpfs, with the current checkout's SQL baseline applied directly. These runs do not establish Atlas diff parity or cross-shard failover. The server-specific tests are skipped without their explicit environment variables.

| Run | Container | Network | Port | Cleanup |
|---|---|---|---|---|
| c480524df45f | zubrium-core-pg-c480524df45f | zubrium-core-qa-c480524df45f | 55439 | absent |
| 9f69d4b9b0fb | zubrium-core-maria-9f69d4b9b0fb | zubrium-core-qa-9f69d4b9b0fb | 55440 | absent |

Both runs used existing images with pulling disabled, no volumes or buckets. The source checkout was used for the Go test overlay. Remaining migration orchestration, catalog switching and failure-injection acceptance are open.


## Workflow and live routing

PASS on SQLite: TestSQLitePartitionMigrationWorkflowRecovery and
TestSQLiteShardMigrationCoordinatorAcceptance. These cover a lost fence
acknowledgement, target orphan rejection, durable copy/replay, catalog switch,
activation, cleanup, live routing refresh and authenticated workflow submission.
The coordinator test also checks idempotent submission and unauthenticated denial.
