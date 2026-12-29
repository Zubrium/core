## ADDED Requirements

### Requirement: Resource admission honors cancellation and deadlines

The Core resource manager SHALL reject canceled requests and requests whose queue wait has expired before returning a permit. Queue capacity and queue timeout refusals SHALL remain recognizable as overload and SHALL expose their distinct causes. A rejected request SHALL NOT retain a permit.

#### Scenario: Cancellation while waiting for admission

- **WHEN** a caller is canceled before the manager can grant or hand off a permit
- **THEN** acquisition returns the context error and releases any assigned permit

#### Scenario: Queue deadline and capacity

- **WHEN** a queued request exceeds its configured wait or the queue is already full
- **THEN** acquisition returns the corresponding overload cause without retaining a permit
