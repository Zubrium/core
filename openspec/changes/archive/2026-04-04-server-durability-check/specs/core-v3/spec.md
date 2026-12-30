## ADDED Requirements

### Requirement: Server durability settings are checked

For non-Standalone profiles Core SHALL inspect observable database durability
settings before exposing each PostgreSQL or MariaDB primary pool, including
replacement primaries. Inspection failure or unsafe settings SHALL reject the
pool. Placement proofs SHALL remain required independently.

#### Scenario: PostgreSQL disables durable commit

- **WHEN** a primary reports fsync or full_page_writes disabled, or synchronous_commit is not on or remote_apply
- **THEN** Core rejects the pool

#### Scenario: MariaDB does not flush a commit

- **WHEN** InnoDB does not flush on every commit or enabled binary logging does not sync on every commit
- **THEN** Core rejects the pool

#### Scenario: Inspection fails

- **WHEN** Core cannot read the settings
- **THEN** Core rejects the pool
