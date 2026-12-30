## ADDED Requirements

### Requirement: Observation benchmarks use the complete test overlay

The routing observation benchmark SHALL use the same test source overlay as
the test runner, including package-private helpers required by the benchmark's
package. It SHALL run without executing the test cases.

#### Scenario: A routing test depends on a helper in another test file

- **WHEN** the observation benchmark is invoked
- **THEN** the helper is available and both routing and recorder benchmarks build
