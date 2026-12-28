# Coordinator admission and freshness acceptance

The working tree following `1da9058` was tested with Go and Atlas 1.3.0.

| Scenario | SQLite | PostgreSQL 16 | MariaDB 11.4 |
|---|---|---|---|
| Executor required, lost executor, replay | pass | pass | pass |
| Bounded concurrent admission | pass | pass | pass |
| Expiry at deadline, running task preserved | pass | pass | pass |
| Latest version, supersession, stale and replay | pass | pass | pass |
| Deduplication, scope and input isolation | pass | pass | pass |

`python3 tests/run.py e2e --verbose --run WorkflowAdmission` ran against
fresh databases in disposable containers, with a temporary SQLite database.
The server run used run ID `54b49e21954e` before the deadline test was made
deterministic. The updated deadline test was also run under the race detector
on SQLite three times. PostgreSQL and MariaDB were subsequently rerun as part
of schema verification when available. Run cleanup removed both named
containers and their network. No named volumes were created.

`python3 tests/run.py unit`, `python3 tests/run.py e2e`,
`python3 tests/run.py lint`, `go vet ./...` and `go build ./...` passed.
Atlas projection comparison matched SQLite and MariaDB. PostgreSQL had only
the documented sequence-default difference. These checks do not establish
production throughput or full Core v3 acceptance.
