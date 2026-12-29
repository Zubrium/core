# Core v3 authority transport evidence

Base: dee5f7b. Local checks on the working tree, 2026-12-29.

| Check | Result | Scope |
|---|---|---|
| `go test ./...` | pass | module compilation |
| `go vet ./...` | pass | module packages |
| `go build ./...` | pass | module packages |
| `python3 tests/run.py lint` | pass | repository lint |
| `GOFLAGS=-race python3 tests/run.py unit` | pass | unit suite |
| `GOFLAGS=-race python3 tests/run.py e2e` | pass | local E2E suite |
| `GOFLAGS=-race python3 tests/run.py e2e --run '^TestMeasuredEvidenceOverMutualTLS$'` | pass | final forged-evidence rejection case |

Transport scenarios use disposable TLS certificates and synthetic placement
claims. They cover authenticated exchange, unauthorized peers and scopes,
bounds, cancellation, concurrency and rejection of forged evidence. They
do not establish real infrastructure placement or measurement accuracy.
The remote measurement client is independently revalidated by a local
`VerifiedSource`. No physical failure injection was performed.
