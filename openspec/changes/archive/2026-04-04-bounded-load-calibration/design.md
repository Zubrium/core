## Decision

Use the existing gated arrival-rate runner and SLO. Each stage lasts 60
seconds with a 10-second ramp. The stage list ends at 1,200 RPS. Release
peak and endurance remain separate confirmation runs.

## Failure behavior

Keep the failed stage and exit nonzero. Runtime errors and generator
aborts stop the run. No automatic release promotion follows calibration.
