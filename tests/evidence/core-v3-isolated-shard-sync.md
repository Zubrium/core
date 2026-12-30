# Independent shard reconciliation

The periodic shard synchronizer now continues after an individual record
fails and returns joined errors identifying each failed shard. Catalog read
failure still prevents any reconciliation. Cancellation stops the pass.

| Input | Expected | Result |
|---|---|---|
| Offline, healthy, denied, healthy | All four visited, both errors retained | Race unit PASS |
| Cancellation during first record | Second not visited, cancellation and original error retained | Race unit PASS |

`GOFLAGS=-race python3 tests/run.py unit --package ./presentation/bootstrap --run '^TestShardSync' --verbose`
passed 2/2. This tests the reconciliation loop with controlled callbacks.
It does not establish startup with an unavailable shard or physical failover.

Full checks passed `go test ./...`, `go vet ./...`, `go build ./...`,
`python3 tests/run.py lint`, race-enabled unit and E2E runners, and
`openspec validate --all --strict --no-interactive` (12/12).
The runners discovered 397 unit and 165 E2E entries. External-service cases
without configured disposable targets are skipped.
