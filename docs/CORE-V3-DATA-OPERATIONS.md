# Core v3 data operations

## Local commits

Register a persistent namespace with a Commit configuration. Its Operations
map defines the retention period for each permitted operation ID. The caller
must retain the complete CommitToken, including IssuedAt, for retries.
The token identity includes the timestamp. A token expires at its configured
deadline even after its receipt has been pruned.

Commit requires all mutations and events to belong to the same logical
partition. Receipts are scoped to the module, namespace and partition. Reuse
the identical request to resolve an uncertain outcome. A different request
with the same token returns a conflict. An expired token is rejected.
PruneCommitReceipts scans a bounded page and returns the next cursor.

## Durable events

Configure subscribers, retention, per-partition bytes, total bytes, pending
count per subscriber and partition, retry delay and retry budgets explicitly.
The sum of partition byte allocations may not exceed the namespace total.
Ordering keys must resolve to the mutation partition using EventPartition.
Events, sequence heads, quota accounting, mutations and receipts commit
atomically. Internal records move with their partition.

ListEventKeys scans one bounded page of internal records. Continue while the
returned cursor is nonempty, even if a page contains no ordering keys.
NextEvent returns the next unacknowledged event for a subscriber and key.
The same event ID is returned until AckEvent succeeds. Consumers must
persist external effects idempotently. Acknowledgement does not prove that
an external effect occurred.

FailEvent records a temporary or permanent failure. Temporary failures pause
after the configured attempt budget. ResumeEvent with operatorRetry=false
requires a trusted dependency recovery signal and consumes a recovery round.
Permanent failures and exhausted recovery rounds require operatorRetry=true.
The host must authorize operator actions before calling this method.
PruneEvents removes only an acknowledged, expired prefix and releases its
quota atomically. Journal configuration is fingerprinted in the partition.
Changing it requires a controlled journal transition after draining.
The current API rejects mismatched configuration.

DeliverEvents runs a bounded scanner for one configured subscriber. The host
supplies a cancellation-aware handler, a trusted dependency recovery probe,
and concurrent-safe observation and pause callbacks. Paused keys are reported
on each scan. Only temporary pauses within the recovery budget can resume
automatically. Permanent pauses require an authorized operator retry.
Independent keys run concurrently. Multiple processes may deliver the same
event, so handlers must persist effects idempotently by event ID. Cancellation
or failure before acknowledgement leaves the event available for replay.

## Counters

Strict counters use CAS and return the committed value. An unknown write
outcome must be resolved by the caller before another increment is attempted.
Striped counters require an explicit key limit and stripe configuration.
IncrementStripedCounter returns no global value. EstimateCounter reads
independent stripes. SnapshotCounter tries a double collect, then fences
stripes briefly and verifies their revisions. Paused writers wait within the
configured pause budget and the key admission limit. Expired fences can be
replaced after a process failure. A failed snapshot never returns a value.
