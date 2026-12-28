# Core v3 acceptance

Runtime candidate `1c2b3c6`. Subsequent changes contain evidence and QA port
allocation only. The release tag identifies the final tree.

| Gate | Result | Evidence |
|---|---|---|
| Go unit, lint, E2E, build | PASS | [Go](https://github.com/Zubrium/core/actions/runs/52267534741) |
| Atlas dialects | PASS | [Atlas](https://github.com/Zubrium/core/actions/runs/52267534898) |
| PostgreSQL integration | PASS | [Integration](https://github.com/Zubrium/core/actions/runs/52267534739) |
| Six storage combinations | 6/6 | [Real storage](https://github.com/Zubrium/core/actions/runs/52267534765) |
| Recovery matrix | 6/6 | [Recovery](https://github.com/Zubrium/core/actions/runs/52253958486) |
| PostgreSQL fenced promotion | 1/1 | [Failover](../tests/evidence/core-v3-fenced-failover.md) |
| Offline transfers | PASS | [Offline transfer](https://github.com/Zubrium/core/actions/runs/52267535169) |
| v2/v3 paired comparison | 6/6 | [Comparison](../tests/evidence/core-v3-comparison-52234734153.md) |
| 15-minute peak and 2-hour endurance | 6/6 each | [Load](../tests/evidence/core-v3-release-load.md) |
| Four workload smoke profiles | 4/4 | [Workloads](../tests/evidence/core-v3-workloads.md) |

Local checks included `go test ./...`, `go vet ./...`, `go build ./...`,
`GOFLAGS=-race python3 tests/run.py unit`, and the repository E2E runner.
The paired comparison uses three pairs per round and repeats a regression
above 5%. See the load evidence for passing targets and prior failed runs.

Production placement proofs require a trusted infrastructure adapter.
The fenced PostgreSQL test uses a controlled local fence. Independent
physical zones and dedicated-host maximum capacity have not been verified.
Shared-runner RPS are lower bounds. These deployment-specific guarantees
must be validated by the operator on the target infrastructure.
