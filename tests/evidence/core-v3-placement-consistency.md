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
