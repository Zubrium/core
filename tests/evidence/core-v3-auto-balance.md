# Automatic balancing prototype

An explicitly configured scope and trusted measurement provider feed the planner.
The runtime checks the catalog generation and owner, then submits an idempotent
Coordinator migration. The existing migration fence and catalog remain authoritative.

| Check | Result |
|---|---|
| `python3 tests/run.py unit --run TestController --verbose` | 2 passed |
| `python3 tests/run.py e2e --run TestSQLiteAutomaticBalanceMigratesPartition --verbose` | 1 passed |
| `go test ./...`, `go vet ./...`, `go build ./...` | passed |
| `python3 tests/run.py unit`, `e2e`, `lint` | passed |
| `go test -race -count=3` with test overlay for controller and SQLite migration | passed |

The SQLite E2E uses synthetic measurements and two disposable databases. It waits
for the migration to finish before checking reads. Production measurement collection,
resource-aware cancellation of a move already copying, and replanning after cancellation
remain unverified and incomplete. The feature is opt-in. Do not treat this as the
full automatic balancing acceptance gate.
