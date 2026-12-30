# SQLite invalidation progress

## Regression

On `bff7e00`, `TestSQLiteInvalidationOverflowConcurrentReader` timed out.
A second run with the old implementation in a Go overlay captured a goroutine
blocked receiving at `sqlite_invalidation.go:64`, while other publishers waited
for the bus mutex. A consumer can empty the channel between `len` and receive.

The fix uses non-blocking receives while draining under the bus lock. The
full-clear marker is then sent while other publishers and cancellation remain
excluded. Existing rollback and overflow tests cover marker semantics.

| Check | Result |
|---|---|
| Old implementation, concurrent reader and four publishers | Failed; blocked receive confirmed by Go timeout stack |
| `GOFLAGS=-race python3 tests/run.py unit --run '^TestSQLiteInvalidationOverflowConcurrentReader$'` | Passed |
| `python3 tests/run.py lint` | Passed |
| `go test ./...`, `go vet ./...`, `go build ./...` | Passed |
| `GOFLAGS=-race python3 tests/run.py unit` | Passed |
| `python3 tests/run.py e2e` | Passed locally; external-service cases may skip |
| `npx --yes @fission-ai/openspec@2.5.0 validate --all --strict --no-interactive` | 12/12 passed |

This establishes a real invalidation deadlock. It does not establish that the
deadlock caused the earlier SQLite/FS latency failures.
