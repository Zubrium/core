## Purpose

Определяет действующие требования и границы контракта «Coordinator persistence contract».

## Детальные требования

### Coordinator persistence contract

#### Ownership

Coordinator remains a Core application service. Its domain ports describe
durable operations and neutral task/workflow state. Infrastructure implements
one repository over the unified database layer. The executor is supplied
through the existing scoped composition; Core does not know product handlers,
engines or bus operation registries.

#### Atomicity and recovery

A claim selects an eligible task in the permitted class and configuration
epoch and atomically establishes owner, lease, attempt and increasing fencing
token. Competing claimers cannot own the same lease. Use database time for
lease decisions. A renewal requires a live matching owner, epoch and token.
An expired or superseded owner cannot complete, emit children or cancel
another owner's work.

Completion commits the result, child tasks and dependencies together. Validate
the graph and idempotency fingerprint before commit. Preserve join semantics,
terminal states, retention, bounded retries and cancellation. Unknown commit
outcomes are reconciled from durable records. On restart recover expired
leases within the attempt budget. A database outage closes unsafe operations
and readiness; a transient conflict is handled only within configured bounds.

Polling is sufficient for correctness on all backends. Optional PostgreSQL
notifications are hints and reconnect safely; lost notifications cannot
lose work. Preserve class isolation, backpressure and graceful quiescence.

#### Acceptance

Use the same scenarios on PostgreSQL, SQLite and MariaDB for concurrent claims,
lease expiry and renewal races, stale fencing, result/child atomicity,
idempotency, cancellation, epoch changes, restart, unavailable database and
uncertain acknowledgement. Test multi-instance races on server databases and
exclusive process ownership on SQLite. Measure idle and loaded behavior against
the existing implementation with identical settings and explicit SLOs.

#### Short transport interruptions

A typed SQL transport disconnect is distinct from a rolled-back busy write.
Stop claiming on lost ownership or unknown errors. On disconnect discard any
unconfirmed claim, wait the pool polling interval and make a fresh fenced
claim. The instance heartbeat independently bounds availability by the last
confirmed lease. Retry heartbeats only within that existing budget.
A lost acknowledgement may have committed. Never replay that write in the
busy loop. Leave it to fenced recovery. Keep diagnostics free of raw driver
messages. Verify the classification and recovery under injected SQL outages.

## Requirements

### Requirement: Coordinator persistence contract

Система MUST обеспечивать следующее поведение: Только один получает действующую аренду; устаревший владелец не может завершить задачу. Полный контракт и ограничения приведены в разделе «Детальные требования».

#### Scenario: Проверка контракта

- **WHEN** Два исполнителя одновременно запрашивают одну доступную задачу
- **THEN** Только один получает действующую аренду; устаревший владелец не может завершить задачу
