# PostgreSQL recovery across host filesystems

| Input | Expected | Result |
|---|---|---|
| Two distinct host filesystem device IDs | Separate primary and standby data paths | 16777233 and 16777240 |
| Synchronous streaming with `remote_apply` | Standby reports `sync` before writes | PASS |
| Four writers, 60 idempotent inserts each, controlled primary stop and promotion | All acknowledged rows survive, no duplicates, old transaction rejected | 240 acknowledged, 240 verified, 248 retry attempts, 220 acknowledgements after promotion |
| Stop and remove owned resources | Both paths absent, listener ports closed | PASS |

`CORE_TEST_PG_BIN=<postgresql-16-bin> CORE_TEST_EXTERNAL_ROOT=/Volumes/Data GOFLAGS=-race bash tests/replica/postgres-two-filesystems.sh`
ran `TestSQLPrimaryTwoFilesystemsLoadRecovery` with PostgreSQL 16.16. Run
`9a8a6a61e692f2e4` used loopback ports 49198 and 49199, database
`core_qa_replica_9a8a6a61e692f2e4`, and the two directories
`/private/tmp/core-pg-disks-9a8a6a61e692f2e4` and
`/Volumes/Data/core-pg-disks-9a8a6a61e692f2e4`. The script verified cleanup;
a separate check confirmed both paths absent and both ports closed. Test
credentials were generated for this run and removed with the owned directories.

This is a controlled process stop and promotion on one host. It does not
establish physical disk failure, independent nodes, production fencing or
MultiZone acceptance. Retry counts depend on scheduling. The test resolver is
controlled by the test and is not a production authority.

Full local verification passed `go test ./...`, `go vet ./...`,
`go build ./...`, `python3 tests/run.py lint`, and race-enabled unit and E2E
runners. The runners discovered 399 unit and 166 E2E entries. External-service
entries without configured targets were skipped. OpenSpec strict validation
passed 12/12. The native PostgreSQL run above was executed separately.
