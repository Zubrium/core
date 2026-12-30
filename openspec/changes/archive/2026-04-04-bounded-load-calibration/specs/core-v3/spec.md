## ADDED Requirements

### Requirement: Bounded capacity calibration

The load runner SHALL offer a bounded ascending calibration with the
same latency, error and throughput gates as release runs. It SHALL retain
the first failing stage and stop before offering the next stage.
An operator MAY select up to 20 strictly increasing integer rates from 1
through 1,200 to refine an observed interval.

#### Scenario: A stage exceeds its SLO
- **WHEN** a calibration stage violates an SLO
- **THEN** the report records the stage and the runner exits nonzero without starting the next stage

#### Scenario: All calibration stages pass
- **WHEN** every configured stage passes
- **THEN** the report identifies the highest passing target for subsequent release confirmation
