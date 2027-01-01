## Why

Measure and improve Core capacity, recovery and shard scaling on reproducible isolated infrastructure. Existing shared-host measurements cannot establish independent physical scaling or a system maximum.

## What changes

- Establish repeatable baselines across all six database/storage combinations and workloads.
- Verify shard routing, migration, fencing, failover, hot keys and recovery under load.
- Profile measured bottlenecks and repeat paired measurements after changes.
- Record physical topology, limits, failures, recovery and cleanup with exact revisions.

## Impact

Approved measurement plan. Core Balanced 600/s for 15 minutes and 480/s for two hours are engineering targets. Stability, durability and absence of confirmed regressions are mandatory. CDN capacity is accepted separately after Core verification. Physical MultiZone is deferred without trusted infrastructure.
