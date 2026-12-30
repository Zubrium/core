## ADDED Requirements

### Requirement: SQLite invalidation publication makes progress

SQLite cache invalidation publication SHALL remain non-blocking when a
subscriber concurrently consumes a full buffer. Overflow SHALL replace pending
notifications with a full-clear marker. Subscription cancellation and further
publication SHALL remain possible after overflow.

#### Scenario: Concurrent consumption during overflow

- **WHEN** a publisher encounters a full buffer while a subscriber consumes it
- **THEN** the publisher completes without waiting for another notification
