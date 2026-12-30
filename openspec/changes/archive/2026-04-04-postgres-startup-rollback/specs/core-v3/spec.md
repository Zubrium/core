## ADDED Requirements

### Requirement: Failed PostgreSQL shard startup closes acquired pools

After a later PostgreSQL shard fails to open, startup SHALL release all
previously acquired connections. A corrected configuration SHALL start without
manual connection cleanup.

#### Scenario: The second database does not exist

- **WHEN** the system and first shard open and the second database is absent
- **THEN** startup fails, no prior sessions remain, and startup succeeds after the disposable database is created
