# Active placement consistency

The implementation rejects duplicate logical resource identities and conflicting
node-to-zone claims across active proofs, including concurrent registrations
and renewals. Expired proofs cannot authorize writes.

## Local verification

| Check | Result |
|---|---|
| New regression cases before the fix | Failed as expected |
| Targeted resilience tests with race detector | 4/4 passed |
| `go test ./...` | Passed |
| `go vet ./...` | Passed |
| `go build ./...` | Passed |
| `python3 tests/run.py lint` | Passed |
| `GOFLAGS=-race python3 tests/run.py unit` | Passed |
| `GOFLAGS=-race python3 tests/run.py e2e` | Passed |
| `openspec validate --all --strict --no-interactive` | 12/12 passed |

These tests use synthetic placement proofs. They do not establish physical
failure-domain isolation, fencing, or production readiness.

A subsequent race regression additionally verifies that cancellation during
proof refresh is returned as `context.Canceled`, while writes remain denied.
The five targeted cases passed with the race detector.

At `295614f` the complete local checks were repeated. `go test ./...`,
`go vet ./...`, `go build ./...`, lint, race unit and race E2E all passed.
The first sandboxed race run could not bind loopback sockets. The repeated
run used permission for temporary loopback listeners and passed. No external
integration services were used by this run.
