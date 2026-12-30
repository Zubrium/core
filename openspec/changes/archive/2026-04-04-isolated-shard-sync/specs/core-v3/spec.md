## ADDED Requirements

### Requirement: Independent shard reconciliation

A synchronization pass SHALL reconcile every catalog record independently.
A failure for one shard SHALL be reported without preventing reconciliation
of other shards. Cancellation SHALL stop the pass. Catalog failure SHALL
prevent reconciliation without changing local placement.

#### Scenario: An endpoint is unavailable

- **WHEN** one shard fails reconciliation while another can be attached
- **THEN** the healthy shard is reconciled and the failed shard is reported

#### Scenario: Synchronization is canceled

- **WHEN** the context is canceled during a pass
- **THEN** no further records are reconciled and cancellation is returned
