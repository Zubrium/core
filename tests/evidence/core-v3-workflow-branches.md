# Workflow branch recovery

SQLite acceptance passed for independent branches after terminal failure and lease expiry. A dependent join is cancelled with dependency_failed. The workflow remains running until independent work finishes, then reports failure.

`go test ./...`, `go vet ./...`, `go build ./...`, `python3 tests/run.py unit` (268 entries), `python3 tests/run.py e2e` (104 entries, environment-dependent skips possible), and `python3 tests/run.py lint` passed. The two targeted SQLite cases passed with verbose output. Server-dialect acceptance for these new branches remains outstanding.
