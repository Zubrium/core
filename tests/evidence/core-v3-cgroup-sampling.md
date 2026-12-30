# Linux cgroup v2 sampling and snapshot validation

The verified-source regression initially accepted three invalid inputs. After
the fix, the race-enabled unit test rejects a missing configured shard,
unsynchronized windows, and partition demand above its shard contribution.

`CgroupSampler` reads `cpu.stat`, `memory.current` and `io.stat` from an
explicit cgroup v2. It checks the boot and cgroup identity, requires an exact
device inventory and rejects counter resets. Memory is an endpoint gauge.
It does not infer a partition's usage or supply lock and queue metrics.

The [preflight](core-v3-cgroup-preflight.txt) describes a disposable Linux
arm64 container, without network or volumes. The test binary ran against its
real cgroup. The final live test observed one device and 8,110,080 memory bytes.
The parser, live sampler and counter-reset tests passed. The labeled container
and exact temporary files were removed after the run. The test skips when the
required cgroup controllers are absent.

Commands included `GOOS=linux GOARCH=arm64 CGO_ENABLED=0 go build ./infrastructure/db/metrics`,
the corresponding `amd64` build, and
`GOFLAGS=-race python3 tests/run.py unit --package ./application/measurements --run '^TestVerifiedSourceRejectsIncompletePhysicalInventoryAndWindows$' --verbose`.
The current working tree also passed `go test ./...`, `go vet ./...`,
`go build ./...`, `python3 tests/run.py lint`,
`GOFLAGS=-race python3 tests/run.py unit` (382 entries) and
`GOFLAGS=-race python3 tests/run.py e2e` (162 entries). Entries include tests
that skip when external resources are not configured. Strict OpenSpec validation
passed 12/12 specifications. The Linux live test above was run separately.
This verifies raw counters only. A trusted source of all eight metrics,
partition attribution, physical identity and independent capacity validation
are still required for automatic balancing acceptance.
