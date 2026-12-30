## ADDED Requirements

### Requirement: Explicit composite measurement source

Core SHALL combine routing measurements with an explicitly configured trusted
physical adapter only for complete windows and matching placement generations.
It SHALL reject missing or unattributed routing observations and validate all
physical evidence before returning a snapshot.

#### Scenario: An operation has no partition attribution
- **WHEN** a required routing window contains an unattributed operation
- **THEN** the composite source rejects the snapshot

#### Scenario: A physical measurement is missing
- **WHEN** the physical adapter omits evidence for a required metric
- **THEN** the composite source rejects the snapshot
