# Cancellable replica opening

Two regression tests failed before the fix because a canceled reader and
shutdown waited on the opening mutex. Three targeted race tests passed after
the fix, including partial-pool disposal and retry.

## PostgreSQL streaming smoke

`GOFLAGS=-race bash tests/replica/postgres-streaming.sh` passed
`TestSQLReplicaStreamingConsistency` (1/1). The test paused replication,
checked stale-read fallback, and accepted an eligible replica.

| Resource | Run `e12f0f3838f9` |
|---|---|
| Containers | `core-v3-read-e12f0f3838f9-primary`, `core-v3-read-e12f0f3838f9-standby` |
| Network | `core-v3-read-e12f0f3838f9-net` |
| Volumes | `core-v3-read-e12f0f3838f9-pv`, `core-v3-read-e12f0f3838f9-sv` |
| Database | `core_qa_replica_e12f0f3838f9` |
| Loopback ports | 59511, 59512 |
| Temporary path | `/tmp/core-v3-read-e12f0f3838f9` |
| Image | Existing `postgres:16-alpine`, no pull |
| Cleanup | Script verified containers, volumes, network and path absent |

This is a local streaming test, not a physical failover or fencing proof.

## Local verification

`go test ./...`, `go vet ./...`, `go build ./...`, `python3 tests/run.py lint`,
`GOFLAGS=-race python3 tests/run.py unit` and
`GOFLAGS=-race python3 tests/run.py e2e` passed. The first lint run caught
formatting after a comment edit. Formatting was corrected and the full set
was repeated successfully. `openspec validate --all --strict --no-interactive`
passed 12/12 after archiving the change.
