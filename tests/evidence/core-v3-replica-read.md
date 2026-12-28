# Core v3 replica read evidence

- `go test ./...`, `go vet ./...`, `go build ./...` passed.
- `python3 tests/run.py unit` passed, 268 entries.
- `python3 tests/run.py e2e` passed, 102 entries selected. Environment-dependent cases can skip.
- `python3 tests/run.py lint` passed.
- Targeted `go test -race` with the test overlay passed for application/readrouting.
- `tests/replica/postgres-streaming.sh` passed TestSQLReplicaStreamingConsistency against PostgreSQL 16 streaming replication. It paused replay, verified fallback for a newer revision, accepted an older eligible revision, and rejected the primary as a replica.
- Run d0df9d76fab9 used containers core-v3-read-d0df9d76fab9-primary and -standby, network -net, volumes -pv and -sv, database core_qa_replica_d0df9d76fab9, ports 60147 and 60148. Cleanup verified.
- MariaDB replica reads and the full bootstrap with a provider-specific identity verifier were not exercised on a replicated deployment. Bounded-staleness MariaDB reads use the primary.
