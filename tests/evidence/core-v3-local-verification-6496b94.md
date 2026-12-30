# Local verification at 6496b94

The code at `6496b94` was checked locally on macOS. Go dependencies were
already present and `GOPROXY=off` was set. The following commands exited
successfully.

| Command | Result |
|---|---|
| `go test ./...` | PASS |
| `go vet ./...` | PASS |
| `go build ./...` | PASS |
| `python3 tests/run.py lint` | PASS |
| `GOFLAGS=-race python3 tests/run.py unit` | PASS, 385 selected entries |
| `GOFLAGS=-race python3 tests/run.py e2e` | PASS, 163 selected entries |
| `openspec validate --all --strict --no-interactive` | 12/12 specifications |

The full race unit suite ran at `7bc20aa` with the MariaDB controller
resource limits. The full race E2E suite ran with the initial physical SQLite
test added in `094eefb`. The final change extended only that opt-in test.
It passed separately with the race detector at `6496b94` using two
filesystems. Runtime code was unchanged between those checks.
Selected entry counts include tests that skip without external configuration.
They are not counts of externally accepted scenarios.

The [PostgreSQL](core-v3-cross-node-postgres.md),
[MariaDB](core-v3-mariadb-failover.md) and
[physical SQLite](core-v3-physical-sqlite-shards.md) checks have separate
resource inventories and cleanup results. Their controlled failures do not
establish production infrastructure fencing or full physical resilience.

The latest GitHub Actions status was not verified. No immutable Core RC
or CDN release acceptance is claimed.
