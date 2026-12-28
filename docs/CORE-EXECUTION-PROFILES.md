# Core execution profiles

Set `RuntimeConfig.ExecutionProfile` explicitly. The host owns its HTTP listeners
and product handlers and must start them only for the corresponding profile.
All processes sharing a server database must use the same Coordinator contract
fingerprint and compatible storage settings. SQLite remains single-process owned.

| Profile | Host gateway | Product task pools | Core maintenance pools | Core periodic maintenance |
|---|---|---|---|---|
| `Full` | yes | yes | yes | yes |
| `Gateway` | yes | no | no | no |
| `Worker` | no | yes | no | no |
| `Maintenance` | no | no | yes | yes |

A gateway can enqueue declared work without running its handlers. Core does not
own the host's HTTP listener and cannot disable it. Cache invalidation remains
active in every profile. Gateway cache warmup is enabled for Full and Gateway.
File repair and partition migration are Core maintenance pools.

## Task admission

Configure `Admissions` for every declared task class and `CoreAdmission` for
Core maintenance classes. The latter must admit immediate work. Set an explicit
`MaxPending` for each policy. `RequireExecutor` checks the leased cluster-wide
executor registry for a new request. `AllowQueued` accepts bounded durable work
without a worker. `Scheduled` requires an explicit `AvailableAt` and never
claims work before that time. A matching idempotent replay returns its existing
receipt even when the queue is full or the executor has stopped. A changed input
still conflicts. Admission policy is part of the Coordinator fingerprint.

Each admission policy also requires an explicit `FreshnessPolicy`. Use
`KeepUntilComplete` for mandatory work. `ExpireAfter` requires a positive
microsecond-aligned `MaxWait`. `LatestOnly` requires a key and increasing
version on each start. `Deduplicate` requires a key and an empty idempotency
key and derives the receipt from the scoped input. See the Core v3 spec for
retention and replacement semantics.

Acceptance covers expiry, replacement, stale versions, deduplicated requests,
queue limits and executor loss on SQLite, PostgreSQL and MariaDB. The server
checks require fresh disposable databases and the pinned Atlas binary.

Admission uses a durable lock per registered task class. Independent classes do
not serialize on the cluster runtime row. Existing receipts are read without
that lock. Expiration and replacement use conditional workflow updates so
concurrent claims cannot be superseded after starting.
