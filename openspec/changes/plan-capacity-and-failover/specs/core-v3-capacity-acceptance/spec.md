## ADDED Requirements

### Requirement: Reproducible capacity measurement

Core SHALL record exact revisions, workload, offered and successful rates, latency percentiles, errors, resource limits and topology for each measured stage. Core Balanced SHALL target 600 operations/s for 900 s and 480/s for 7200 s. These are engineering targets; stability, durability and no confirmed regression are mandatory. Normal-phase SLO SHALL be p95 <= 100 ms, p99 <= 250 ms and unexpected errors <= 0.1%.

#### Scenario: A stage exceeds its SLO
- **WHEN** a calibrated stage violates its declared latency or error threshold
- **THEN** the report records the failed stage and does not claim that rate as sustained capacity

#### Scenario: A suspected regression exceeds five percent
- **WHEN** paired results on identical hardware exceed the 5% tolerance
- **THEN** the run is repeated before a regression is confirmed

### Requirement: Shard scaling evidence

Core SHALL compare 1/2/4/8 shards under fixed-total and fixed-per-shard budgets. Physical scaling claims SHALL require independently verified physical placement. PostgreSQL, SQLite and MariaDB with FS and S3 SHALL be evaluated separately, identifying real S3, MinIO and mocks.

#### Scenario: Multiple files share one disk
- **WHEN** a test uses several SQLite files on one device
- **THEN** the report labels the result as shared-device scaling

### Requirement: Recovery and consistency evidence

Core SHALL test controlled shard loss, stale writers, interrupted moves and fenced primary promotion on disposable resources. Reports SHALL distinguish acknowledged data, unknown outcomes and retries. Critical RPO 0 requires proven synchronous replication and fencing; RTO <= 30 s is a recovery target for the declared failure scope.

#### Scenario: A stale writer resumes
- **WHEN** the former primary or partition owner resumes after fencing
- **THEN** writes are rejected and acknowledged data is verified on the current owner

#### Scenario: A topology cannot prove synchronous durability
- **WHEN** a deployment uses asynchronous replication or lacks fencing
- **THEN** the report does not claim zero data loss for primary loss

### Requirement: Adaptive isolation

Core SHALL measure balancing with bounded forecasts, cancellation under overload and independent progress during hot-key contention. Explicit counter modes and read coalescing SHALL preserve their declared consistency guarantees.

#### Scenario: A move overloads a partition
- **WHEN** the measured forecast exceeds the configured resource budget
- **THEN** automatic movement is cancelled or replanned without blocking independent operations

### Requirement: Safe fault campaigns

Core SHALL verify ownership of all fault targets and record exact run resources before injection. Unverified targets SHALL be refused. Campaigns SHALL cover process and database loss, network and I/O delay, full queues, lost acknowledgements, restart and interrupted moves.

#### Scenario: An endpoint is not owned by the run
- **WHEN** the controller cannot verify disposable ownership
- **THEN** no fault is injected and the scenario is reported as unverified

### Requirement: Workflow notification isolation

Core SHALL wake local workflow waiters and subscribers only for their own workflow ID. It SHALL release local notification state after the last observer exits. Polling SHALL continue to discover remote commits and recover lost notifications.

#### Scenario: Another workflow completes

- **WHEN** a local worker commits a task for workflow A while workflow B has a waiting client
- **THEN** only observers of A are signaled and B continues waiting until its own signal or polling deadline

#### Scenario: Last observer exits

- **WHEN** the final waiter or subscriber exits
- **THEN** the local notification entry is removed

### Requirement: Local child task wakeup
Core SHALL wake only the local worker classes of newly committed, immediately
available child operations. Failed commits SHALL NOT wake workers. Polling
remains necessary for remote or scheduled work.

#### Scenario: A workflow emits a child in another class
- **WHEN** a local worker commits a child operation for a different enabled class
- **THEN** the target class wakes immediately without waiting for its polling interval

#### Scenario: Child commit fails
- **WHEN** a worker cannot persist its outcome
- **THEN** no child class is signaled

### Requirement: Physical two-device shard comparison
Core SHALL compare one SQLite shard on either device and two shards on distinct
verified filesystem devices under fixed-total and fixed-per-shard budgets.
Results SHALL record the shared CPU, workload, latency, throughput and cleanup.

#### Scenario: Both paths share a filesystem device
- **WHEN** the test resolves both run-owned paths to the same device
- **THEN** it refuses the physical comparison

#### Scenario: Two independent filesystem devices are available
- **WHEN** three alternating rounds run against each single-device baseline and the two-device layout
- **THEN** the report records measurements and verifies every final revision


### Requirement: PostgreSQL single-row read overhead

PostgreSQL pool-level single-row reads SHALL use the native PostgreSQL driver with the same parameter, scan and no-row semantics as the existing repository contract. Transactional operations SHALL retain their transaction ownership and isolation.

#### Scenario: An authoritative credential is checked
- **WHEN** a pool-level credential lookup succeeds or returns no row
- **THEN** the current credential is read from PostgreSQL and a missing row maps to the Core no-row error

#### Scenario: A query returns an array
- **WHEN** a pool-level query binds and scans PostgreSQL arrays
- **THEN** the values retain their element order and type

### Requirement: Writer admission diagnostics

SQLite writer admission SHALL be observed separately from SQL and pinned admission. Capacity reports SHALL record the explicit interactive queue bound.

#### Scenario: The SQLite writer queue is full
- **WHEN** a writer cannot acquire admission within its configured bound
- **THEN** the report identifies writer overload independently of SQL pool overload

### Requirement: Admission budget tuning after endurance failure

When a long run fails, Core acceptance SHALL retain the failed gate and
compare explicit SQL admission budgets on fresh disposable databases. Each
configuration SHALL use the same workload, SLO and queue limit, with at least
two 60-second samples at both 480 and 600 offered operations per second.
The tuning run SHALL report each gate separately; a collected sample is not a
release pass. A selected budget requires a new full peak and endurance run.

#### Scenario: An endurance run exceeds its latency or error gate
- **WHEN** a budget is changed after examining a failed run
- **THEN** the original failure remains recorded and the new budget is independently tested
