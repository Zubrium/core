# Automatic balancing observation windows

Scope: the change based on `5e6f299`. `Window`, `MinWindowDuration`,
`MaxSampleGap` and `MaxSampleAge` are explicit per-policy values. A complete
production measurement adapter and its physical infrastructure validation
remain open.

| Scenario | Expected | Evidence |
|---|---|---|
| Two overloaded points span less than the configured duration | No migration; no automatic SQLite provisioning | `TestPlanRequiresMinimumObservationSpan`; `TestSQLiteCapacityRequiresMinimumObservationSpan` |
| Gap between observations exceeds the configured maximum | No migration; no automatic SQLite provisioning | `TestPlanRequiresBoundedSampleGap`; `TestSQLiteCapacityRequiresBoundedSampleGap` |
| Duration and gap exactly meet the configured boundaries | Sustained decision remains possible | Same four tests |
| Missing, negative, inconsistent or unattainable observation bounds | Reject policy without defaults | `TestBalancingRejectsInvalidObservationWindows` |
| Real SQLite automatic migration, cancellation/replan and bounded shard provisioning | Existing workflows continue with explicitly configured valid windows | `TestSQLiteAutomaticBalance*`; `TestAutomaticSQLiteShardProvisionBounds` |

Before the fix, the two short-window tests and the two excessive-gap tests
failed because both the planner and SQLite capacity check treated the supplied
points as sustained. The prior exact-age boundary test was updated to
explicitly permit its one-minute sample gap.

`GOFLAGS=-race python3 tests/run.py unit --run
'^Test(Controller|Plan|NeedsSQLite|SQLiteCapacity|BalancingRejects)'` passed
24 selected test functions. `GOFLAGS=-race python3 tests/run.py e2e --run
'^Test(SQLiteAutomaticBalance|AutomaticSQLiteShardProvisionBounds)'` passed
three selected E2E functions (the replan function includes two subcases).
The E2E measurement values are controlled; they are not production telemetry.

The full local suite also completed with exit 0: `GOFLAGS=-race python3
tests/run.py unit` (317 selected functions), `python3 tests/run.py e2e`
(132 selected functions, with external-service prerequisites not provisioned),
`python3 tests/run.py lint`, `go test ./...`, `go vet ./...` and
`go build ./...`. The targeted invalid-window test and lint were repeated
after adding the negative-duration case.
