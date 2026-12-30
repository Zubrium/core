# SQL write guard regression

An in-memory SQLite probe executed an insert after `SELECT 1;` through
`QueryRow`. The original guard forwarded it without a write proof, and the
table contained one row. `TestGuardedPoolCannotWriteThroughSelect` reproduced
this using a denied proof. After the fix the query is rejected and the table
remains empty. The same test covers locking reads, `SELECT INTO`, unknown and
quoted calls, comments and SQLite bracket-quoted function names.

`GOFLAGS=-race python3 tests/run.py unit --package ./infrastructure/db --run 'Test(ReadStatement|GuardedPool)' --verbose`
passed 4/4 entries. `TestReadStatementRestrictedDialect` also checks allowed
PostgreSQL and SQLite read syntax and rejects ambiguous forms.

On Apple M4, Go 1.26.4, `BenchmarkReadStatement` with `-benchtime=300ms`
and `-benchmem` measured 707 ns/op and 0 allocations for the ASCII path on the
example session query. This is a microbenchmark, not a workload capacity
measurement.

Final working-tree checks passed `go test ./...`, `go vet ./...`,
`go build ./...`, `python3 tests/run.py lint`, and race-enabled unit and E2E
suites with 385 and 162 selected entries respectively. External-service tests
may skip when not configured. OpenSpec 2.5.0 strict validation passed 12/12.
