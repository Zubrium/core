# Automatic balance placement validation

Scope: change based on `3a9b0cb`. The controller validates every partition
mentioned in the measurement snapshot against the authoritative namespace map
and requires a measurement shard for every current owner in that map. It does
not prove that a provider measured other namespaces or every shared physical
resource; that remains a requirement for a production measurement adapter.

| Scenario | Expected | Evidence |
|---|---|---|
| Current namespace owner omitted from measurements | Reject decision, no workflow | `TestControllerRejectsIncompleteAndStalePlacementObservations/missing_owner` |
| A non-candidate partition has a stale owner | Reject decision, no workflow | `TestControllerRejectsIncompleteAndStalePlacementObservations/stale_other_partition` |
| Same two inconsistencies during pre-fence recheck | Return an error; runtime cancellation policy stops automatic copying | `TestControllerRecheckRejectsIncompleteAndStalePlacementObservations` (2 subcases) |
| Catalog read outlasts the sample window | Cancel recheck | `TestControllerRecheckCancelsWhenCatalogReadOutlastsWindow` |
| Catalog unavailable | Propagate failure | `TestControllerRecheckPropagatesCatalogFailure` |
| SQLite migration, cancellation and replan | Workflows continue with matching catalog and controlled live-timestamp observations | `TestSQLiteAutomaticBalance*` (2 functions; replan includes 2 subcases) |

Before the fix, the two new decision subcases each submitted a workflow, the
two recheck subcases returned no error, and the slow-catalog recheck did not
cancel. Afterwards, `GOFLAGS=-race python3 tests/run.py unit --run
'^Test(Controller|Plan|NeedsSQLite|SQLiteCapacity|BalancingRejects)'` passed
27 selected functions; `GOFLAGS=-race python3 tests/run.py unit --run
'^TestController'` passed 14 functions including the additional catalog failure
test. `GOFLAGS=-race python3 tests/run.py e2e --run
'^Test(SQLiteAutomaticBalance|AutomaticSQLiteShardProvisionBounds)'` passed
three functions on disposable SQLite resources, including two replan subcases.

A further disposable SQLite run added `stale_other_partition` to
`TestSQLiteAutomaticBalanceCancelsAndReplansDuringCopy`. After one copied
page, the controlled source reported an incorrect owner for the other
partition. The runtime cancelled the move, retained the original map and
records, cleaned the standby data, and completed a later replan. The command
`GOFLAGS=-race python3 tests/run.py e2e --run
'^TestSQLiteAutomaticBalanceCancelsAndReplansDuringCopy$'` passed the one
function with all three subcases (pressure relief, unavailable measurements
and stale other partition).

The full local commands completed with exit 0 before adding that extra E2E
subcase: `GOFLAGS=-race python3 tests/run.py unit` (321 selected functions),
`python3 tests/run.py e2e` (132 selected functions, with external-service
prerequisites not provisioned), `python3 tests/run.py lint`, `go test ./...`,
`go vet ./...` and `go build ./...`. The affected E2E function was then
repeated as above and lint repeated after the test change.
