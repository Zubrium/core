# Resource admission verification

Base runtime `3a18190352cb56eb255ed06c3532d3cb5b664a51`. The OpenSpec migration
preserves the upstream file-class requirement. Checks below apply to the
resource-admission change in the same commit as this report.

## Regression

| Input | Expected | Result |
| --- | --- | --- |
| Cancel after the initial context check, before the manager lock | Context error, no permit or admitted count | Reproduced an erroneous grant before the fix; passes after it |
| Cancel a queued request while a permit is released | Context error, no retained permit | Pass |
| Hold the manager lock past the queue deadline, then release capacity | `ErrQueueTimeout` and `ErrOverloaded`, no permit | Pass |
| Fill the queue and wait for an independent timeout | Distinct `ErrQueueFull` / `ErrQueueTimeout` | Pass |
| SQL admission rejected before execution | Preserve unavailable, overload and specific cause | Pass |

## Local checks

| Command | Result |
| --- | --- |
| `python3 tests/run.py unit --verbose` | Exit 0; 367 top-level passes, 0 skips |
| `python3 tests/run.py lint` | Exit 0 |
| `python3 tests/run.py e2e --verbose` | Exit 0; 93 top-level passes, 64 skips and 12 subtest skips |
| `go test ./...`, `go vet ./...`, `go build ./...` | Exit 0 for each |
| `go test -p 2 -race -count=3 -overlay=../admission-overlay.json -tags=core_test_sources ./application/resource ./infrastructure/db` | Exit 0; overlay contains the two corresponding unit test files |
| `npx --yes @fission-ai/openspec@2.5.0 validate --all --strict --no-interactive` | 12/12 specs passed |

The local E2E run used an environment without server credentials. Skipped
server, S3 and opt-in load cases are not accepted by this run. The Go workflow
also runs the full unit suite with the race detector on GitHub Actions.

## Prior endurance failure

[Run 52574227887](https://github.com/Zubrium/core/actions/runs/52574227887)
failed its SQLite/FS case after 5,227.6 of 7,200 seconds. Its artifact reported
14 errors across the stage and a 30-second error-rate abort. The harness logged
resource queue overload. The available evidence does not establish why the
burst occurred or that this cancellation fix resolves it. Repeat the required
endurance and paired comparison on the new revision before release.
