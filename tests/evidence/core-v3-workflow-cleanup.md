# Workflow cleanup and schema evidence

- SQLite: TestWorkflowCleanupSurvivesCancellationAndRestart passed. The cancelled work lost its lease, the cleanup survived reopening the database, and the final status reported cancelled / cleanup succeeded.
- `go test ./...`, `go vet ./...`, `go build ./...` passed.
- `python3 tests/run.py unit` passed (268 entries), `python3 tests/run.py e2e` passed (105 entries selected; external cases may skip), `python3 tests/run.py lint` passed.
- Atlas community v1.3.0 validated the three histories. Schema projections were compared to histories for SQLite, PostgreSQL and MariaDB. PostgreSQL retained the documented Atlas Community sequence-default difference.
- Disposable schema run f499827e951b used containers core-v3-schema-f499827e951b-pg and -maria, ports 62246 and 62247, databases core_qa_schema and core_qa_dev, tmpfs data and /tmp/core-v3-schema-f499827e951b. Cleanup verified.
- PostgreSQL and MariaDB cleanup after cancellation passed in the later CI run listed below.

The shared test now closes the original database pool without releasing its
Coordinator instance, opens a new pool, registers a second instance, repeats
cancellation and completes cleanup. The SQLite case passed locally under
`GOFLAGS=-race python3 tests/run.py e2e --verbose --run '^TestWorkflowCleanupSurvivesCancellationAndRestart$'`.
[CI run 52335413151](https://github.com/Zubrium/core/actions/runs/52335413151)
passed both PostgreSQL and MariaDB variants under the race detector. Each used
a disposable Atlas-managed database and a restricted runtime principal. This
simulates process loss by closing and reopening a pool and registering a new
Coordinator instance. It does not kill a separate operating-system process.
