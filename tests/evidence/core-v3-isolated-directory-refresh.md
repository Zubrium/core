# Independent directory refresh

| Input | Expected | Result |
|---|---|---|
| First catalog lookup fails, second succeeds | Failed snapshot unchanged, second refreshed, error returned | Race unit PASS |
| Context canceled during first lookup | No further refresh, both errors retained | Race unit PASS |

`GOFLAGS=-race python3 tests/run.py unit --package ./application/routing --run '^TestDirectoryRefresh' --verbose`
passed 2/2. This tests directory reconciliation with a controlled catalog,
not physical failover. Ownership validation remains unchanged.

Full checks passed `go test ./...`, `go vet ./...`, `go build ./...`,
`python3 tests/run.py lint`, race-enabled unit and E2E runners, and OpenSpec
strict validation 12/12. The runners discovered 399 unit and 165 E2E entries.
External-service cases without disposable targets are skipped.
