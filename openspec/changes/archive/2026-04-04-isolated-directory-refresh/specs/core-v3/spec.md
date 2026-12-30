## ADDED Requirements

### Requirement: Independent directory refresh

A directory-wide refresh SHALL attempt every namespace independently and
report failures. It SHALL retain the previous verified snapshot on failure.
Cancellation SHALL stop further refreshes.

#### Scenario: One namespace fails

- **WHEN** one catalog lookup fails and another succeeds
- **THEN** the successful namespace refreshes and the caller receives the failure

#### Scenario: Refresh is canceled

- **WHEN** the context is canceled
- **THEN** the remaining namespaces are not refreshed
