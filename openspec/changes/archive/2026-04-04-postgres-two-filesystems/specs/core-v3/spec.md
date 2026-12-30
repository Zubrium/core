## ADDED Requirements

### Requirement: Controlled database recovery is exercised across host filesystems

The disposable PostgreSQL recovery test SHALL verify distinct host filesystem
identities, synchronous replay before stopping the primary, and preservation of
acknowledged idempotent writes after promotion. It SHALL reject the old
transaction and remove only resources owned by its run. This test SHALL NOT
satisfy independent-node or production fencing acceptance.

#### Scenario: Primary stops during concurrent writes

- **WHEN** four writers submit stable-key inserts while the primary is stopped and the standby is promoted
- **THEN** all acknowledged rows are present exactly once and the old transaction cannot commit

#### Scenario: Disposable run completes

- **WHEN** the controller stops its owned database processes
- **THEN** it removes only its marked directories and verifies their absence
