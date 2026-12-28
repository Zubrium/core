# Balancing and cancellation

The planner evaluates synchronized, bounded-age measurement windows for requests,
CPU, memory, stored bytes, disk I/O, latency, lock waits and queues. Each metric
identifies its physical resource, so moving between two SQLite files on the same
disk does not reduce disk pressure. A proposal requires sustained pressure, a
minimum predicted reduction of global peak utilization, and an expired
partition cooldown.

Measurements and capacities must use matching units. Shared-resource samples
report each shard's contribution. Missing or misaligned samples produce no
proposal. An explicitly configured controller submits durable migrations and
rechecks the proposal before each copy step and before fencing. Measurement
failure cancels an automatic move safely and permits a later proposal. IDs
coalesce attempts within a measurement-age window. Manual operator migrations
remain independent of the automatic planner.

Cancellation first records the `cancelling` phase in the catalog. The source
fence is then changed by compare-and-swap to an active tombstone for that
migration. A stale copy worker cannot re-enable capture. The target is retired
before its copied records are removed in bounded pages. The cleanup cursor
advances only after deletion commits, so retries after a lost acknowledgement
are safe. The claim is released after cleanup. If the source was already fenced,
cancellation resolves to `fenced` and completes the original switch instead.
The catalog never grants a second owner during cancellation.

Every sample in the selected window must be within `MaxSampleAge`. Partition
demand is checked against its source shard's own measured contribution, even
when multiple shards share a resource. A proposal is rejected if its destination
would exceed a configured capacity. Exact capacity and age boundaries are
accepted. An inconsistent demand fails validation and cannot trigger a move.
