# Local filesystem placement cross-check

Base 75f40e2, working tree, 2026-12-29, macOS.

| Scenario | Result |
|---|---|
| Two directories on the same filesystem | rejected for two required copies |
| Distinct observed devices | accepted by the negative check only |
| Inaccessible directory or symlink | rejected |
| Remote target | still requires independent authority |
| Standalone | unchanged |

Local checks passed `go test ./...`, `go vet ./...`, `go build ./...`,
`python3 tests/run.py lint`, `GOFLAGS=-race python3 tests/run.py unit` and
`GOFLAGS=-race python3 tests/run.py e2e`. The real filesystem scenario uses
temporary directories. The distinct-device case uses an injected device
lookup. This is not a physical MultiDisk, MultiNode or MultiZone proof.
