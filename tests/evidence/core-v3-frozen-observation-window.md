# Frozen observation window

| Input | Expected | Result |
|---|---|---|
| Stop after a complete bucket, advance the clock beyond retention | Frozen bucket remains readable | Regression failed before fix, passed after |
| Read a window after Stop | Reject | PASS |
| Existing window, rollover, concurrency and clock rollback tests | Preserve behavior | 4/4 race tests passed |

`GOFLAGS=-race python3 tests/run.py unit --package ./application/measurements --run '^(TestStoppedAttemptRecorderRetainsFrozenWindow|TestAttemptRecorder.*)$' --verbose`
The balancing planner still validates sample freshness independently.
