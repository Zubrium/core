# Execution profiles

`TestExecutionProfilesSelectIndependentPools` covers the four local pool selections.
`TestGatewayQueuesUntilFullProfileStarts` uses a disposable SQLite/FS runtime,
queues work in Gateway, restarts in Full, and verifies a single execution and
status retrieval. This does not establish multi-process PostgreSQL acceptance.

`go test ./...`, `go vet ./...`, `go build ./...`, `python3 tests/run.py unit`,
`e2e`, `lint`, and `go test -tags=core_load_harness,core_test_sources ./tests/load/...`
passed. Host HTTP listener selection remains the host's responsibility.
