## ADDED Requirements

### Requirement: Failed shard startup releases acquired resources

If a later configured shard cannot be opened, startup SHALL fail and release
all previously acquired database and object-store locks. A corrected startup
SHALL be able to acquire those resources without manual cleanup.

#### Scenario: A second SQLite shard cannot open

- **WHEN** the system and first shard open and the next shard points to a directory
- **THEN** startup fails, the acquired locks are released and a corrected configuration starts
