## ADDED Requirements

### Requirement: Long-lived SQL connections do not consume query admission

Core SHALL bound pinned connections separately from active SQL operations. The
operator SHALL explicitly configure the pinned connection limit. The database
pool SHALL have room for both budgets and any dedicated listener. A pinned
connection SHALL acquire ordinary SQL admission for each query or transaction.
Closing or discarding it SHALL release its pinned permit exactly once.
Resource status SHALL report the pinned lanes separately from SQL lanes.

#### Scenario: An object transfer holds a connection

- **WHEN** pinned connections remain open during external object I/O
- **THEN** independent SQL queries can acquire their normal admission budget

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
