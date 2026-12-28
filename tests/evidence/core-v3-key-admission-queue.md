# Local key admission queue

Scope: the Core working tree based on `9d079a2`, with the key admission queue
change in the commit containing this evidence. The queue is process-local and
namespace-local. These checks do not prove global multi-process fairness,
production capacity, or automatic hot-key detection.

| Input and expected result | Evidence |
|---|---|
| Occupied key: the next request waits and is admitted after release | `TestKeyQueueWaitsThenAdmits` |
| Overlapping batch: later requests cannot overtake; unrelated key progresses when capacity permits; cancellation releases reservations | `TestKeyQueueFIFOIndependentAndCancellation` |
| Two waiters for the same key: FIFO admission and per-key overflow | `TestKeyQueueFIFOAndPerKeyBound` |
| Batch requires more queued key references than available: reject without partial acquisition | `TestKeyQueueReferenceLimitAndBatchAtomicity` |
| Queue timeout and concurrent cancellation/release: explicit failure and no leaked grant | `TestKeyQueueTimeoutAndGrantCancelRace`, 100 race iterations |
| Queue deadline already elapsed at scheduling: reject instead of granting | `TestKeyQueueDoesNotAdmitAfterDeadline` (controlled deadline) |
| Missing queue bounds: invalid configuration | `TestKeyQueueRequiresExplicitBounds` |
| Existing atomic batch, concurrency, store scoping and compatible coalesced reads | `TestKeyLimiter*`, `TestStoreKeyLimitIsScopedAndReleased`, `TestCoalescingSharesOneKeyAdmission` |

The initial `TestKeyQueueWaitsThenAdmits` failed against `9d079a2` because the
second request was rejected immediately. After implementation, the targeted
11 test functions passed with `GOFLAGS=-race python3 tests/run.py unit --run
'^Test(KeyQueue|KeyLimiter|StoreKeyLimit|CoalescingSharesOneKeyAdmission)'`.
An intermediate test run exposed a race in the controlled deadline test; the
access was synchronized and the checks repeated successfully.

The following subsequent local commands completed with exit 0:

- `GOFLAGS=-race python3 tests/run.py unit` (305 selected test functions).
- `python3 tests/run.py e2e` (131 selected test functions; external-service
  prerequisites were not provisioned locally, so this is not evidence that
  PostgreSQL, MariaDB or S3 scenarios ran).
- `python3 tests/run.py lint`.
- `go test ./...`, `go vet ./...`, `go build ./...`.

The queue limits bound waiters and key references, not a separately measured
byte budget. Additional realistic contention/load and multi-process checks
remain required before release acceptance.

A further disposable SQLite test, `TestSQLiteHotKeyQueuePreservesIndependentCounter`,
held one hot counter operation before its SQL read, started another operation
on that key, and committed an independent counter while the hot operation was
held. After releasing it, both hot increments committed and the stored result
was 2; the independent result was 1. `GOFLAGS=-race python3 tests/run.py e2e
--run '^TestSQLiteHotKeyQueuePreservesIndependentCounter$'` passed (1/1). The
controlled hold isolates the queue and is not a production load benchmark.

For commit `05f1d77`, GitHub Actions passed [the six SQLite/PostgreSQL/MariaDB
with FS/MinIO combinations](https://github.com/Zubrium/core/actions/runs/52390419124)
and [four load smoke combinations](https://github.com/Zubrium/core/actions/runs/52390418968).
The [integration workflow](https://github.com/Zubrium/core/actions/runs/52390418917)
passed its main job; its separate real-S3 job was skipped.
