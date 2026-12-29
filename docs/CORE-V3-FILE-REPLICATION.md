# File replication in Core v3

File replication is explicitly enabled through `RuntimeConfig.FileReplication`.
It requires `FileBlocks` and an explicitly configured repair worker. Without
replication, files use the configured primary object store. Existing files are
not silently moved to new targets.

## Placement and acknowledgements

Each target has a stable ID, an object-store configuration and an operator
supplied failure-domain identifier. Each file has an explicit immutable class: critical, rebuildable or ephemeral.
`FileReplicationConfig.Policies` specifies copies and minimum confirmations for
each class. Fixed placement uses the first class-specific number of targets. `Minimum` is the required number of independently
verified copies before the file and upload request become ready. A successful
write reads each copy back and checks its length and SHA-256. A lost write
acknowledgement is resolved by verification. The threshold is never reduced
during an outage.

The placement is persisted before streaming starts. Confirmations and the
block manifest are committed with the ready state. Keep target IDs configured
until all files placed on those targets have been deleted. IDs must continue
to identify the same physical storage. Failure-domain labels are operator
assertions, not proof of independent hardware.

## Reads and repair

Full and range reads verify whole blocks before returning bytes. A failed
block is retried against the other recorded destinations. Failed reads report
the target as suspect with a bounded SQL timeout. A missed report can leave
a bad copy unrecognized until another read detects it.

The maintenance loop scans pending placements in pages and schedules
idempotent Coordinator workflows by file and placement generation. A worker
checks the file state under the same advisory lock used by deletion, verifies
sources before replacing a bad copy, and records successful repairs. Failed
workflows can be retried after the configured cooling interval. Each execution
uses the Coordinator's configured attempt and timeout limits. Repair requires
an active Coordinator and its Core file-repair worker.

Deletion closes access before removing all recorded copies. If a target is
unavailable, the deleting record is retained and maintenance retries cleanup.
Late repairs cannot recreate a deleted file. The primary object store remains
responsible for staging objects.

## Limits

Physical failure domains require independent infrastructure verification.
An unread file has no periodic full integrity audit. A missing class policy is
rejected. Migration 010 requires an empty files table; use the offline v2
upgrade with an explicit `--file-class` when importing legacy files.

## Active streams

Every Runtime requires explicit `FileReadPolicies` for all three classes. `RevokeActive`
rechecks authorization at `RecheckInterval` with `CheckTimeout` and closes
the stream on a failed check. `DrainActive` allows an already opened stream
to finish until `MaxLifetime`. Both modes reject new reads after deletion
or authorization revocation. The lifetime also bounds stalled reads.
The policy is selected from the class stored with the file. Changing a class
while replaying an upload request is a conflict.

## File sharding

File replication can explicitly opt into hash placement with
`FileReplicationConfig.Sharding = &FileShardingConfig{Strategy: "hash"}`.
Rendezvous hashing selects the configured number of distinct targets per new
object. The selected IDs are recorded before writing bytes and remain the
authoritative read, repair and deletion destinations. Changing the inventory
affects new objects only. Retain old target IDs and locations until their
objects have been removed or explicitly relocated. Failure-domain and minimum
acknowledgement checks still apply to every selected copy.

Omitting the optional sharding configuration retains fixed target ordering.
The host must explicitly choose its placement policy in its own configuration.
