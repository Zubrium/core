# Scoped list attribution

On macOS arm64 with Go 1.26.4, the original implementation marked every
physical list call as unattributed, including scopes with exactly one possible
partition on that owner. The new unit test reproduced 9 failures across
affinity, internal and distinct-owner hash lists. Shared-owner hash and striped
lists remained unattributed. The SQLite runtime E2E expectation was updated
from 2 known / 1 unknown to 3 known / 0 unknown.

| Check | Result |
| --- | --- |
| `GOFLAGS=-race python3 tests/run.py unit --package ./application/routing --run 'TestSnapshot(ObservesPhysicalAttemptsWithoutKeys\|AttributesListsOnlyToUniqueOwnerPartition)' --verbose` | 2/2 entries, 15/15 list-operation cases passed |
| `GOFLAGS=-race python3 tests/run.py e2e --package ./presentation/handlers --run '^TestSQLiteRuntimeRecordsRoutingAttempts$' --verbose` | 1/1 passed |
| `go test ./...`, `go vet ./...`, `go build ./...` | passed |
| `python3 tests/run.py lint` | passed |
| `GOFLAGS=-race python3 tests/run.py unit` | passed, 383 entries selected |
| `GOFLAGS=-race python3 tests/run.py e2e` | passed, 162 entries selected |

The full suites used temporary loopback listeners and disposable SQLite files.
Selected entry counts include tests that skip when external services are not
configured. These checks do not establish physical resource attribution or
close the balancing and placement release gates.
