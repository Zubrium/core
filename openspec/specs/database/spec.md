## Purpose

Определяет действующие требования и границы контракта «Unified relational persistence».

## Детальные требования

### Unified relational persistence

#### Status and scope

Target contract for the persistence refactoring. The current implementation is not
evidence of completion. This specification covers PostgreSQL, SQLite and MariaDB.
Core owns the database; CDN and other consumers see only the existing Core
presentation capabilities. One database represents one logical system.

#### Dependencies and implementation

All inter-layer persistence, object-storage and cache ports live in `domain`.
Technical interfaces used solely inside an infrastructure adapter may remain
private to infrastructure. Domain has no imports from other Core layers or
SQL, ORM, driver or network packages. Application uses domain ports and owns
policies and use cases. Infrastructure implements those ports. Core
`presentation/bootstrap` constructs the services. After successful startup,
`presentation/handlers` owns the lifecycle and closes resources.
No SQL handle, driver or infrastructure type crosses into domain, application
or the public capabilities.

Use one implementation per repository in `infrastructure/db/repositories`.
The shared SQL interfaces live in `infrastructure/db`. Only bootstrapping,
offline transfer and dialect adapters may select backend-specific behavior.
Repositories cannot import a driver or dialect package. The adapter packages
share binding, scan and Atlas helpers through their parent `db/adapters`.
Use GORM for connection/transaction integration and parameter binding, with
handwritten SQL through Raw/Exec. No ORM-generated persistence, hooks or
AutoMigrate. Prefer portable SQL. Any necessary dialect-specific operation
must be explicit, localized and covered by the same behavioral tests. Drivers,
transaction setup, error classification and connection lifetime remain
infrastructure details. Never interpolate untrusted values into SQL.

Configuration explicitly selects `postgres`, `sqlite` or `mariadb`.
Reject missing, unknown or contradictory settings before opening resources.
Credentials come from secret configuration. No backend fallback. SQLite keeps
its private local-file ownership and exclusive process lock. Server databases
may support multiple Core instances under the same configuration epoch.

#### Guarantees

All backends preserve the same authorization, credential-bound session,
file metadata, upload/staging, file-index, module-data and Coordinator
contracts. Keep persistent and explicitly bounded ephemeral modes where
already supported. Ephemeral data never silently becomes persistent.

Transactions preserve atomic batches, revision CAS and ABA protection,
namespace isolation, uniqueness and fail-closed authorization. Map driver
errors to stable domain errors. A failed or uncertain commit is reconciled
from durable state before retrying an externally visible effect. Retries are
bounded and honor context cancellation. Never retry arbitrary operations.

Coordinator claims, renewals, completions, cancellation and recovery use
atomic conditional writes and transactions. Lease time is authoritative
in the database. Fencing rejects stale owners and epochs. Result and child
emissions commit together. Polling is the portable correctness mechanism;
PostgreSQL notifications may only accelerate wake-up. Preserve class-scoped
claims, limits, idempotency, retention and shutdown semantics. SQLite writer
contention and server deadlocks are classified and retried only within
explicit bounds. See the architecture and concurrency contracts for workflow
invariants.

#### Schema and Atlas

Keep the schema as a directory organized by logical group, currently
`migrations/schema/<group>.hcl`. This is the single logical source of truth.
Use logical HCL files per group, including explicit types, nullability,
defaults, keys, checks, indexes and references. Groups include access, files,
uploads, file_index, data and coordination. The `data` group owns the logical records table. Use `data.records` on
PostgreSQL and the corresponding `data_records` table on SQLite and MariaDB.
Internal package paths and storage-specific symbols use `data`. The public
`ModuleData` capability and scoped module identity retain their contracts.
Do not retain aliases for the old internal package or schema. Published tags
and historical evidence remain immutable. The new clean baseline and explicit
transfer procedure cover the renamed physical objects. The source format and its
validation are owned by Core; it is not native Atlas DDL.

The generator lives outside `migrations/`. Atlas consumes a deterministic
dialect projection of the logical schema and writes SQL directly to the
selected `history/<dialect>/` directory. Do not retain a separate directory
of generated schema files. If Atlas requires native HCL files, create them
in a run-owned temporary directory outside the repository and remove only
those files after the run. The history contains SQL and `atlas.sum`.
Preserve JSON shape, UTC times, UUIDs, binary lengths, uniqueness and revision
allocation. Verify unsupported native features separately. Fail on unknown
logical constructs and check reproducibility and drift in CI.

Atlas maintains separate SQL histories and `atlas.sum` under
`migrations/history/{postgres,sqlite,mariadb}/`. Review generated SQL and
add explicit data/rename steps where necessary. Validate checksums, init,
upgrade from the previous supported revision and drift for each dialect.
Runtime applies only its selected history with least privilege; reject
unmanaged or incompatible schemas before modifying them.

Before an incremental migration, verify the previous physical schema seal
and require a revision known to the embedded Atlas history. After Atlas
successfully advances the revision, validate the current inventory and seal
the new physical schema. An interrupted server migration or an unsealed
schema change fails closed on the next startup. Offline transfer requires
every current Atlas revision and its matching checksum.

The initial transition uses a clean init baseline for all three databases.
Do not reset, adopt or rewrite existing installations. Previously published
tags and their migration files remain immutable. Existing databases and
backups require the explicit transfer procedure below.

#### Data transfer

Provide a separate operator-initiated offline transfer command between
supported database types. Require explicit source and new empty destination,
exclusive maintenance access, preflight checks and a dry-run plan. Keep the
source intact. Transfer all durable Core data, including opaque records,
revisions, identities and workflow state, preserving identifiers and
monotonic revision allocation. Reconcile in-flight work under the declared
shutdown/recovery policy. Refuse an inconsistent source or nonempty target.
Verify counts, canonical data checksums, foreign keys and invariants, then
produce a secret-free report. Interrupted transfers cannot become an active
destination. No startup migration or automatic switch. Back up the database
and object store as a consistent pair when required.

#### Acceptance

Run the same behavioral scenarios on all three engines with disposable
resources. Cover fresh init, supported upgrade, drift rejection, failed
transaction, CAS/ABA, access revocation, session modes, scoped records,
concurrent claims, fencing, restart, outages, notifications and shutdown.
Test each database with both object backends. Compare load, latency, CPU,
memory, errors and recovery against the current Core on comparable hardware.
Record actual denominators and limitations. The initial scenario plan is
[tests/PERSISTENCE-ACCEPTANCE.md](../../../tests/PERSISTENCE-ACCEPTANCE.md).

Before a release, run Core checks and the CDN's full build and applicable
integration, browser and end-to-end scenarios against the published Core
version. Cover the existing public capabilities and all enabled profiles.
No unexecuted or mocked-only scenario counts as real-backend acceptance.

## Requirements

### Requirement: Unified relational persistence

Система MUST обеспечивать следующее поведение: Core отклоняет запуск до изменения схемы. Полный контракт и ограничения приведены в разделе «Детальные требования».

#### Scenario: Проверка контракта

- **WHEN** Открывается база с несовместимой схемой
- **THEN** Core отклоняет запуск до изменения схемы

### Requirement: SQLite invalidation publication makes progress

SQLite cache invalidation publication SHALL remain non-blocking when a
subscriber concurrently consumes a full buffer. Overflow SHALL replace pending
notifications with a full-clear marker. Subscription cancellation and further
publication SHALL remain possible after overflow.

#### Scenario: Concurrent consumption during overflow

- **WHEN** a publisher encounters a full buffer while a subscriber consumes it
- **THEN** the publisher completes without waiting for another notification

### Requirement: Long-lived SQL connections do not consume query admission

Core SHALL bound pinned connections separately from active SQL operations.
The operator SHALL explicitly configure the pinned connection limit.

#### Scenario: An object transfer holds a connection

- **WHEN** pinned connections remain open during external object I/O
- **THEN** independent SQL queries can acquire their normal admission budget

### Requirement: Pinned connections preserve SQL admission

Queries and transactions on pinned connections SHALL acquire SQL admission.
Session advisory acquisition and release are exempt from this requirement.

#### Scenario: A pinned connection is released

- **WHEN** a connection is released or discarded
- **THEN** its pinned permit is released exactly once

### Requirement: Resource status separates pinned lanes

Resource status SHALL report pinned lanes separately from SQL lanes.

#### Scenario: Resource status is requested

- **WHEN** the runtime has pinned connections
- **THEN** the status includes their separate lane counters

### Requirement: Session advisory waits preserve SQL admission

Session advisory lock acquisition and release SHALL use the pinned budget
without holding ordinary SQL admission while waiting for the lock.

#### Scenario: An advisory lock is contended

- **WHEN** another connection waits for a session advisory lock
- **THEN** its holder can obtain SQL admission and release the lock

### Requirement: Pinned connection admission is bounded

Pinned requests SHALL use bounded class queues and deadlines. Cancellation,
shutdown and failed physical acquisition SHALL release any assigned permit.

#### Scenario: Pinned budget is exhausted

- **WHEN** another connection is requested after the pinned limit is reached
- **THEN** it waits within the configured class queue and deadline or is rejected
- **AND** cancellation and shutdown release pending or granted permits

### Requirement: Physical pools accommodate admission budgets

Runtime SHALL reject a database pool that cannot hold both admission budgets
and any dedicated listener before opening the database.

#### Scenario: Physical pool is undersized

- **WHEN** the configured pool cannot hold the SQL and pinned budgets
- **THEN** Runtime configuration is rejected before opening the database

### Requirement: Recovery yields when pinned capacity is exhausted

Background object recovery SHALL defer the remaining batch when admission
rejects work. Unfinished objects SHALL remain available for the next pass.

#### Scenario: An active transfer occupies the pinned budget

- **WHEN** recovery cannot acquire a connection within the configured budget
- **THEN** recovery leaves the object unchanged and returns for a later pass
