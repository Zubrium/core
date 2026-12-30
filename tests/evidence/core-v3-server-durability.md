# Server durability checks

The non-Standalone bootstrap uses durable constructors for migration and
runtime primary pools, including dynamically resolved primaries. Each new
physical connection is checked before use. Read-only pools retain their
existing behavior.

| Input | Expected | Result |
|---|---|---|
| PostgreSQL fsync/full_page_writes on, synchronous_commit on or remote_apply | Accept | Unit PASS |
| PostgreSQL fsync or full_page_writes off, unknown or weaker commit mode | Reject | Unit PASS |
| PostgreSQL inspection error | Reject | Unit PASS |
| MariaDB redo flush 1, binlog disabled or sync_binlog 1 | Accept | Connector unit PASS |
| MariaDB delayed redo, unsynced binlog, invalid values or query/read/close error | Reject and close | Connector unit PASS |
| PostgreSQL disposable server, commit off/local/remote_write | Reject | E2E PASS |
| PostgreSQL role changed before reconnect | Reject new connection | E2E PASS |
| MariaDB disposable server, redo flush 2 or sync_binlog 0 | Reject new connection | E2E PASS |

Run `GOFLAGS=-race python3 tests/run.py unit --run
'^Test(PostgreSQLDurabilitySettings|DurableMariaDBConnector)$'` and
`bash tests/replica/server-durability.sh`.

Final server run `951d042f66114a39` used existing PostgreSQL 16 Alpine and
MariaDB 11.4 images, two new labeled containers, one new labeled network,
loopback ports 62491 and 62492, and tmpfs databases. The script reported
cleanup exit 0. No existing volume or server was modified.

Local full checks passed `go test ./...`, `go vet ./...`, `go build ./...`,
`python3 tests/run.py lint`, and the race-enabled unit and E2E runners.
The runners discovered 395 unit and 165 E2E test entries. External-service
tests without configured disposable targets are skipped by the full runner;
the server checks above were run separately against the named disposable
servers. OpenSpec strict validation passed 12/12 specifications.

This is an observable settings check. It does not establish physical
independence, replication, fencing, or continued safety after a server
configuration change. Placement proofs and infrastructure monitoring remain
required.
