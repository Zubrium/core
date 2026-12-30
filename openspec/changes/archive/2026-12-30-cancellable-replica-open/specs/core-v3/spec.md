## ADDED Requirements

### Requirement: Replica pool initialization is cancellable

Concurrent replica readers SHALL share a pool opening without blocking their
own cancellation. Shutdown SHALL cancel opening and wait for any returned pool
to be closed. Failed opening SHALL NOT retain a partial pool.

#### Scenario: An endpoint is slow to open

- **WHEN** a waiting reader is canceled while the pool is opening
- **THEN** the reader returns its context error without waiting for opening

#### Scenario: Shutdown overlaps opening

- **WHEN** shutdown cancels an opening that returns a pool
- **THEN** the pool is closed before shutdown returns

#### Scenario: Opening fails

- **WHEN** opening returns both a pool and an error
- **THEN** the pool is closed and a later read can retry opening
