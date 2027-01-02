## ADDED Requirements

### Requirement: Indexed upload receipt lookup

Core SHALL index the upload receipt object ID on databases that do not
automatically provide a suitable foreign-key index. File deletion and recovery
SHALL preserve idempotency receipts and SHALL not require a full receipt-table
scan to locate an object.

#### Scenario: Delete with a large receipt history

- **WHEN** a file is deleted after many unrelated receipts have been retained
- **THEN** the receipt lookup uses an object ID index and the matching receipt
  remains available for idempotent replay

#### Scenario: Apply to an existing installation

- **WHEN** Atlas applies the next migration to an existing database
- **THEN** the index is created without changing existing receipt data
