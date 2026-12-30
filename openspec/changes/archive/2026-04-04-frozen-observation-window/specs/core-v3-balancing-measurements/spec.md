## ADDED Requirements

### Requirement: Stopped observation retains its frozen buckets

After Stop, the recorder SHALL retain its existing completed buckets without
advancing the overwrite boundary. Reads SHALL reject windows after the stop
boundary and wall-clock rollback. Live balancing still applies its own age
limits to any returned window.

#### Scenario: A stopped recorder is read much later

- **WHEN** a completed window was retained at Stop and wall time advances
- **THEN** the frozen window remains readable and a window after Stop is rejected
