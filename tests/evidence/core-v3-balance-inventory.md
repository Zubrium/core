# System shard inventory and metric completeness

Scope: change based on `2aa6996`. Before the fix a disposable two-shard SQLite
runtime created a third SQLite file when the source reported sustained load for
only one shard. The initial reproduction had incorrect temporary-directory
permissions; after correcting them, it failed for the intended reason:
`provisioned from incomplete inventory`. Unit tests also showed that missing
metric declarations were accepted as zeroes.

| Scenario | Expected | Evidence |
|---|---|---|
| Active shard outside the current namespace omitted from measurements | No automatic migration or SQLite provisioning | `TestControllerRejectsMissingSystemShardMeasurements`; `TestAutomaticSQLiteCapacityRejectsIncompleteShardInventory` |
| Every active shard measured under sustained pressure | Create and register a new disposable SQLite shard | `TestAutomaticSQLiteCapacityAcceptsCompleteShardInventory` |
| Empty, duplicate, inconsistent or unavailable inventory | Reject the decision | `TestControllerRejectsInvalidOrUnavailableShardInventory` |
| Inventory read lasts beyond measurement lifetime | Do not act | `TestControllerRejectsExpiredMeasurementsAfterInventoryRead`; `TestAssessSQLiteCapacityValidatesInventoryAndFreshness` |
| Register, drain, restart and detach a dynamic SQLite shard | Inventory includes static/active/draining shards and excludes detached shards | `TestDynamicSQLiteShardLifecycle` |
| Missing, unknown or invalid sample/partition metrics | Reject, including non-queue metrics during SQLite capacity decisions | `TestPlanRejectsMissingMetricDeclarations`; `TestSQLiteCapacityRejectsMissingAndInvalidNonQueueMetrics`; `TestAssessSQLiteCapacityValidatesInventoryAndFreshness` |
| Existing automatic migration, cancellation and replan | Workflows continue with complete controlled observations | `TestSQLiteAutomaticBalance*` |

`GOFLAGS=-race python3 tests/run.py unit --run
'^Test(Controller|AssessSQLiteCapacity|Plan|NeedsSQLite|SQLiteCapacity|BalancingRejects)'`
passed 34 selected functions. `GOFLAGS=-race python3 tests/run.py e2e --run
'^Test(AutomaticSQLiteCapacity|DynamicSQLiteShardLifecycle|SQLiteAutomaticBalance|AutomaticSQLiteShardProvisionBounds)'`
passed six selected functions, including three replan subcases. All databases
and object directories were created under Go test temporary directories.

The inventory read is authoritative at the moment it occurs but is not yet
transactionally version-fenced with the Coordinator decision. Metric presence
masks do not prove accuracy, resource identity or physical fault-domain
separation. No built-in full production telemetry provider or external
multi-node acceptance is claimed by this evidence.

The full local suite completed with exit 0 on this change:
`GOFLAGS=-race python3 tests/run.py unit` (327 selected functions),
`python3 tests/run.py e2e` (134 selected functions; external-service cases
without configured disposable services are not represented as passes),
`python3 tests/run.py lint`, `go test ./...`, `go vet ./...` and `go build ./...`.
