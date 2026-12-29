# Core v3 candidate checks

Runtime tested: `c3fc06695289ee7aeb83c0fb5b41d2da969339fe`. GitHub-hosted
shared runners. These checks do not establish dedicated capacity or physical
MultiZone isolation.

| Check | Result | Evidence |
| --- | --- | --- |
| Go | PASS | [run](https://github.com/Zubrium/core/actions/runs/52545973434) |
| Server integration | PASS | [run](https://github.com/Zubrium/core/actions/runs/52545973428) |
| Real storage | PASS | [run](https://github.com/Zubrium/core/actions/runs/52545973527) |
| PostgreSQL/MariaDB controlled failover | PASS | [run](https://github.com/Zubrium/core/actions/runs/52545973394) |
| Load smoke | PASS | [run](https://github.com/Zubrium/core/actions/runs/52545973391) |
| Atlas | PASS | [run](https://github.com/Zubrium/core/actions/runs/52545973363) |
| Documentation | PASS | [run](https://github.com/Zubrium/core/actions/runs/52545973351) |
| Offline transfer | PASS | [run](https://github.com/Zubrium/core/actions/runs/52545973350) |
| Peak, 15 minutes | 5/6 | [run](https://github.com/Zubrium/core/actions/runs/52546920232) |
| Paired v2 comparison | 5/6 after repeat | [run](https://github.com/Zubrium/core/actions/runs/52546930932) |
| Endurance, 2 hours | In progress at last check | [run](https://github.com/Zubrium/core/actions/runs/52546925317) |
| Diagnostic CPU profiles | Diagnostic run did not sustain target on second run | [run](https://github.com/Zubrium/core/actions/runs/52549951119) |

SQLite/FS peak at 25 offered RPS recorded p95 133 ms and p99 348 ms against
100/250 ms limits, with zero request errors. PostgreSQL/FS paired comparison
at 250 RPS recorded p95 17.618 to 18.573 ms (+5.42%) after a second round,
and p99 19.239 to 20.066 ms (+4.30%). The allowed regression is 5%.
CPU profiles showed database and socket work dominating both versions; they
do not establish a single cause for the observed regression.

Local runtime checks passed `go test ./...`, `go vet ./...`, `go build ./...`,
`python3 tests/run.py lint`, `GOFLAGS=-race python3 tests/run.py unit` and
`GOFLAGS=-race python3 tests/run.py e2e`. A later public placement-authority
constructor was tested separately with a local mTLS authority and invalid
signature rejection. It does not create physical proofs.
