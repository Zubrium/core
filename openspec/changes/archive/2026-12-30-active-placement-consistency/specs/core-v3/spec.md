## ADDED Requirements

### Requirement: Active placement proofs must agree

Core SHALL reject duplicate logical resource identities and contradictory
node-to-zone claims across active placement proofs at startup, registration
and renewal. Concurrent registrations SHALL install at most one conflicting
claim. Expired proofs SHALL NOT authorize writes or block a new placement.

#### Scenario: A resource is registered or renewed with a conflicting zone

- **WHEN** another active proof places the same node in a different zone
- **THEN** Core rejects the new proof and preserves the independent resource

#### Scenario: Two conflicting resources register concurrently

- **WHEN** both proofs assign one node to different zones
- **THEN** at most one registration succeeds
