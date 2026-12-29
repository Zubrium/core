# Session storage verification

The storage contract is defined in [SPEC-session-storage-modes.md](../openspec/specs/session-storage-modes/spec.md).

| Check | Result | Scope |
| --- | --- | --- |
| `python3 -B tests/run.py unit` | PASS | 197 entries, including bounded memory and concurrent revoke/renew |
| `python3 -B tests/run.py lint` | PASS | Repository lint |
| `python3 -B tests/run.py e2e` | PASS | Disposable PostgreSQL 17.5, SQLite and filesystem, Atlas 1.3.0; S3 loopback mock |
| `go test ./...`, `go vet ./...`, `go build ./...` | PASS | Core module |
| `GOFLAGS=-race python3 -B tests/run.py unit --run 'EphemeralSession\|SessionModes'` | PASS | Selected session unit tests |
| `GOFLAGS=-race python3 -B tests/run.py e2e --run 'SessionStorageModes\|SessionHandles'` | PASS | PostgreSQL, SQLite and runtime handle scenarios |

PostgreSQL integration used newly created databases in a private loopback-only
cluster. The optional real-S3 suite was not run. The shared SQL scenarios cover
persistent and ephemeral creation, revocation, capacity, restart, expired
credentials, inactive principals, and the absence of ephemeral SQL rows.
