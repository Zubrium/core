# Coordinator pool isolation

A failed task pool reports a sanitized degradation and its class health.
The Coordinator lease and independent pools remain available. Instance lease
failure remains fatal. Failed pools require a Coordinator restart to recover.

`TestTaskPoolFailureDoesNotStopIndependentClasses` checks two classes and verifies
that a secret in a driver error is not exposed. The SQLite lease-expiry test
checks the degradation channel. `go test ./...`, `go vet ./...`, `go build ./...`,
`python3 tests/run.py unit`, `e2e`, and `lint` passed locally.
