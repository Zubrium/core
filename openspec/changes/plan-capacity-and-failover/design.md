## Boundaries

Core owns storage, shard placement and durable coordination. Infrastructure owns physical replication, fencing and failure-domain evidence. Never inject faults into production or unknown resources. Use unique run IDs, isolated credentials, explicit resource manifests and exact cleanup.

## Measurement

Measure Balanced, read-heavy, write-heavy, hot-key and recovery workloads. Record offered and successful rates, errors, p50/p95/p99, CPU, RSS, I/O, SQL and lock waits, queue age, retries and recovery time. Separate warmup, steady state and drain. Compare against a pinned baseline with identical budgets and repeated paired runs. Repeat a suspected regression above 5% on the same hardware before confirming it.

## Topology

Compare 1/2/4/8 physical shards with fixed total resources and separately with fixed per-shard budgets. Label shared devices, hosts and logical shards explicitly. Only verified independent placement supports physical scaling claims. Defer MultiZone acceptance until trusted independent infrastructure exists.

## Approved targets

Core Balanced targets 600 successful operations/s for 15 minutes and 480/s for 2 hours. These are engineering targets, not unconditional release gates. Stability, durability and no confirmed regressions are mandatory. Normal-phase SLO is p95 <= 100 ms, p99 <= 250 ms and unexpected errors <= 0.1%; declare separate deadlines for uploads and workflows. Record the highest passing stage for every backend and workload.

Test PostgreSQL, SQLite and MariaDB with both FS and S3. Identify real S3, MinIO and mocks separately. Critical data requires RPO 0 only under proven synchronous replication and fencing; target RTO <= 30 s. Report failure scope and unsupported guarantees explicitly. SQLite and asynchronous replication do not imply zero data loss. CDN product capacity is measured independently after Core acceptance.

## Recovery

Inject only verified disposable process, database, network and I/O faults, queue exhaustion, lost acknowledgements, restarts and interrupted moves. Test adaptive balancing with bounded forecasts and cancellation under overload. Verify hot-key isolation, compatible read coalescing, atomic operations and explicit distributed counter policies without starving independent work.

## Two-device SQLite fixture
The disposable load runner may explicitly allocate a private run-scoped
directory on a second filesystem. Odd-numbered SQLite shards use that
directory and even-numbered shards remain in the fixture. The manifest records
both paths before traffic. Device identity must be verified outside the runner;
two paths alone do not establish independent failure domains.

SQLite-only paired comparisons do not require Atlas or MinIO. The comparison
runner requires each executable for the backend that actually uses it.

### Pinned connection budget

Measure pinned and ordinary admission independently under identical workloads. A queue rejection on pinned connections must be distinguished from SQL pool exhaustion. Compare explicit pinned budgets with sufficient SQL connections on disposable runners. Do not change production defaults or relax SLOs based on a short calibration.

### Physical shard count on two devices

Extend the two-device SQLite experiment to 1, 2, 4 and 8 independent
database shards. For more than two shards, alternate placement across the two
verified devices and label the shared-device topology explicitly. Run
three alternating rounds with 32 total connections and with four connections
per shard. Retain the single-device A and B controls. Verify final revisions
and remove only the run-owned database files and directories. This measures
physical database shards on two devices, not four or eight independent disks.
