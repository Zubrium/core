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
for the migration to finish before checking reads. Production measurement collection and multi-node cancellation remain
unverified and incomplete. The feature is opt-in. The later SQLite scenarios
below exercise cancellation while copying and replanning with controlled inputs.
Do not treat these results as the full automatic balancing acceptance gate.

`TestSQLiteAutomaticBalanceCancelsAndReplansDuringCopy` adds two local
race-enabled scenarios. Both wait for a committed copy page, then simulate
either pressure relief or unavailable measurements. The automatic migration
cancels, removes the partial target copy, and leaves independent reads and writes
available. After a later measurement window, a new migration completes with a
workflow limit of two tasks. Both scenarios passed on two disposable SQLite
shards. Measurements are controlled test inputs, so production collection and
multi-node behavior are still separate acceptance work.
