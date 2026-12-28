# Automatic balancing measurement freshness

Scope: the change based on `66bacc8`; the full production measurement
collector is not implemented and these tests do not establish its accuracy.

| Input | Expected result | Evidence |
|---|---|---|
| Samples created while `Snapshot` executes | Evaluate after collection; accept fresh values for a valid move and recheck | `TestControllerAcceptsSamplesCollectedDuringSnapshot` |
| Catalog read outlasts the sample window | Do not submit a move | `TestControllerRechecksFreshnessAfterCatalogDelay` |
| Window expires during planning | Do not submit a move | `TestControllerDoesNotSubmitWhenWindowExpiresDuringPlanning` |
| Future samples, missing clock or clock rollback | Reject without submitting | `TestControllerRejectsMissingClockFutureSamplesAndClockRollback` |
| Recheck window expires during planning | Cancel the automatic move | `TestControllerRecheckCancelsWhenWindowExpiresDuringPlanning` |
| Recheck already cancelled | Return cancellation without calling the source | `TestControllerRecheckDoesNotQueryAfterCancellation` |
| Submission deadline | Earlier of sample-window expiry and caller deadline; propagate an uncertain result as error | `TestControllerBoundsSubmissionByMeasurementAndCallerDeadlines` |
| Fresh samples in a real disposable SQLite workflow | Real partition migration, cancellation and replan complete | `TestSQLiteAutomaticBalanceMigratesPartition`; `TestSQLiteAutomaticBalanceCancelsAndReplansDuringCopy` (2 subcases) |

Before the fix, the fresh-sample test failed with `invalid balancing
measurements`; the delayed-catalog and expired-planning tests submitted moves.
The already-cancelled recheck invoked the source once. After the fix,
`GOFLAGS=-race python3 tests/run.py unit --run '^Test(Controller|Plan|NeedsSQLite)'`
passed 17 selected test functions and `GOFLAGS=-race python3 tests/run.py e2e
--run '^TestSQLiteAutomaticBalance'` passed both selected E2E functions,
including the two cancellation/replan subcases. The source in the SQLite test
uses controlled values with live timestamps, not infrastructure metrics.

The full local checks completed with exit 0: `GOFLAGS=-race python3 tests/run.py
unit` (311 test functions before the final targeted recheck test was added),
`python3 tests/run.py e2e` (132 selected functions; external-service cases
without configured disposable services are not represented as passes),
`python3 tests/run.py lint`, `go test ./...`, `go vet ./...` and `go build ./...`.
After adding the final test, the targeted 17-function race suite and lint were
repeated successfully.

For `5e6f299`, CI passed the [six real storage combinations](https://github.com/Zubrium/core/actions/runs/52393490308),
the [Go checks](https://github.com/Zubrium/core/actions/runs/52393490165),
[Atlas](https://github.com/Zubrium/core/actions/runs/52393490272) and
the [integration workflow](https://github.com/Zubrium/core/actions/runs/52393490200).
The integration workflow's separate real-S3 job was skipped.
