# Core load tests

The test-only harness calls the public Core API using synthetic data. JMeter
sends requests to an authenticated loopback listener on an ephemeral port.
Go benchmarks call the same fixture directly. Neither is included in normal
Core builds. Use Linux or macOS, the Go version in `go.mod`, Python 3.12+ and
Java 17. PostgreSQL also requires the pinned Atlas version used by CI.

## Quick start

Install JMeter into a **new** directory outside the checkout:

```sh
python3 tests/load/install-jmeter.py /absolute/path/to/new-jmeter-directory
python3 tests/load/run.py --profile smoke --backend sqlite-fs \
  --jmeter /absolute/path/to/new-jmeter-directory/apache-jmeter-5.6.3/bin/jmeter --faults
go test -tags=core_load_harness,core_test_sources ./tests/load/bench
go test -tags=core_load_harness,core_test_sources -run '^$' \
  -bench BenchmarkCore -benchmem ./tests/load/bench
python3 -m unittest discover -s tests/load -p 'test_*.py'
```

The installer verifies the pinned SHA-512. Set `JAVA_HOME` and `PATH` if
Java is not on the command path. Reports are written to
`tests/load/reports/<run-id>/` and ignored by Git. Each report includes a
manifest, JMeter samples and HTML, a summary, harness diagnostics and sampled
metrics. The scratch directory and SQLite/FS data are removed after the run.
The manifest records the allocated listener and scratch path. Inspect
`harness.log` and JMeter logs on failure.

## Profiles and gates

`smoke` uses 10 users for 30 seconds. `baseline` uses 50 for 5 minutes.
`stress` steps from 100 to 500 users. `spike` starts 500 users in one
second. `soak` runs for one hour by default and supports an explicit
`--hours 4` through `--hours 24` on a dedicated host. Stage durations and
user counts are defined in `profiles/defaults.json`. Override a profile
for diagnosis with `--users` and `--seconds`. The latter changes every
stage duration. Each virtual user waits `--pace-ms` (100 by default)
between operations. The mixed dataset weights operations by repetition.

Capture a baseline on comparable hardware and backend, then compare:

```sh
python3 tests/load/run.py --profile baseline --backend sqlite-fs --jmeter "$JMETER"
python3 tests/load/run.py --profile stress --backend sqlite-fs --jmeter "$JMETER" \
  --baseline tests/load/reports/BASELINE_RUN/summary.json \
  --slo tests/load/profiles/slo.example.json --require-slo --max-requests 10000000
```

The example SLO is illustrative. Set deployment-specific p95/p99 in
milliseconds, maximum error rate (0–1) and minimum requests/second before
using it as a release gate. Without an SLO, normal request errors still fail
the run and latency is observational. Baseline ratios are informational.
The default request budget is 1,000,000 and the in-flight limit is 1,024.
Increase `--max-requests` for long runs after estimating traffic and disk
usage. `--request-timeout` bounds each operation in seconds.
Use `--no-html` for long runs to retain CSV and JSON without building the
JMeter HTML dashboard. The request budget stops the run when exceeded.
The runner also stops if either the scratch or report filesystem falls below
the configured `--min-free-mib` reserve (1,024 MiB by default).
Any Core runtime error during the normal phase fails the run.

`--faults` runs a separate traffic phase with runtime restart and applicable
SQLite writer-lock, PostgreSQL connection-loss or S3-mock outage checks.
Errors during this phase are recorded separately and excluded from normal
latency gates. A failed recovery check fails the run. The S3 fault proxy
works with the mock only. Private Core pool statistics are unavailable;
PostgreSQL connection counts and queue/lease counts come from a read-only
observer of the disposable database. CPU, heap, goroutines, cache counters
and workflow progress are sampled every two seconds.

## 15-minute capacity test

Run **Core capacity 15m** manually in GitHub Actions. Four independent jobs
exercise SQLite/FS, SQLite/S3-mock, PostgreSQL/FS and PostgreSQL/S3-mock.
Each uses a fresh loopback harness and disposable storage. The normal phase
targets 100 RPS for 2 minutes, 300 for 3, 450 for 3, 600 for 5, 750 for 1
and 900 for 1. JVM startup and the separate 90-second recovery phase are
additional time. The manual `capacity-extended` profile also tests 1200 RPS.
Its stages are 100, 300, 600, 900 and 1200 RPS over 15 minutes.
A shared JMeter Groovy timer schedules arrivals using a monotonic clock.
A stage passes only when observed throughput is within 5% of target,
p95 is at most 100 ms, p99 at most 250 ms, and errors at most 0.1%.
A rolling 30-second error rate above 1% or a Core runtime error stops the
normal phase. A failed stage is retained in the report. Recovery checks run
after the normal phase unless it was aborted.

The job summary and artifacts include per-stage latency, errors, achieved
throughput, JMeter CPU/RSS where Linux process metrics are available, Core
metrics, raw JTL and diagnostics. The highest passing target is an observed
bound for this shared runner. If JMeter, host CPU or storage saturates first,
the intrinsic Core limit remains unknown. S3-mock results do not measure real
S3. Artifacts expire after seven days.

For a local run with JMeter installed, use:

```sh
python3 tests/load/run.py --profile capacity --backend sqlite-fs \
  --jmeter "$JMETER" --faults --no-html --max-requests 1500000
```

For PostgreSQL, supply the disposable resources and Atlas as described below.

## PostgreSQL and S3

Use a fresh, empty PostgreSQL database named
`zubrium_core_load_<run-id>`, separate runtime and migration credentials,
and the `zubrium_core_runtime` role as described in
[Core operations](../../docs/CORE-OPERATIONS.md). Set
`CORE_LOAD_RUN_ID` to a new lowercase alphanumeric ID of 8–24 characters,
`CORE_LOAD_CONFIRM` to the same ID, and
`CORE_LOAD_DATABASE_URL` and `CORE_LOAD_MIGRATION_URL` to the respective
URLs. Both URLs must use loopback, an explicit port and `sslmode=disable`.
Pass `--atlas /absolute/path/to/atlas`. The fixture refuses a database
containing user schemas or tables. The migration account must own the
database and be able to apply migrations.

`postgres-s3` additionally requires an empty bucket named
`zubrium-core-load-<run-id>`, `CORE_LOAD_S3_ENDPOINT` (HTTPS),
`CORE_LOAD_S3_REGION`, `CORE_LOAD_S3_BUCKET`, `CORE_LOAD_S3_KEY` and
`CORE_LOAD_S3_SECRET`. Use credentials restricted to that bucket. The
fixture checks that it is empty. It never drops a database or bucket.
Provision and remove these resources separately, verifying their ownership
and run ID. The other S3 profiles use an in-process mock.

## Dedicated host

`remote.py` runs over SSH against a clean checkout at the exact same
committed revision. Install the tools on that host and supply any credentials
in its environment. Local credentials are never forwarded.

```sh
python3 tests/load/remote.py --target qa-host --checkout /srv/core -- \
  --profile soak --hours 24 --backend sqlite-fs --jmeter /opt/jmeter/bin/jmeter \
  --max-requests 100000000 --no-html
```

Reports remain on the remote host. Do not run against production storage.
GitHub Actions runs short profiles on disposable runners. Use the dedicated
host for multi-hour soak tests.

## Instrumented persistence comparison

Run `python3 tests/load/compare-instrumented.py --workspace /private/empty-dir
--backend sqlite-fs --seconds 30` from the checkout. The workspace must
already exist with private permissions. The script builds the tagged baseline
and current checkout using temporary Go overlays. It does not modify either
source tree. Use an empty disposable workspace with sufficient build space.

The report counts attempted SQL by leading keyword. SQLite transaction
starts are counted as `sql_other`, while driver commit and rollback calls
are not counted. PostgreSQL counts traced queries, including transaction
commands sent through the tracer. SQLite reports all local writer acquisitions
and their elapsed time, including uncontended acquisitions. PostgreSQL samples server lock waits
every 10 ms from a separate connection. Short waits can be missed, and sampled
backend counts are not exact wait durations. SQL instrumentation and sampling
add overhead to both versions. Compare throughput, latency, CPU and peak RSS
on the same host and inspect errors before interpreting results.

For PostgreSQL provide two fresh, separate databases named
`zubrium_core_load_<id>` with distinct run IDs, runtime and migration URLs
through the documented `CORE_COMPARE_{OLD,NEW}_{ID,DATABASE_URL,MIGRATION_URL}`
variables and `CORE_LOAD_ATLAS`. The script never creates or drops databases.
The manual GitHub Actions workflow **Persistence comparison** provisions these
resources in its own hosted PostgreSQL service and retains JSONL results.

## Release comparison and real storage

`Core real storage matrix` provisions six independent PostgreSQL, SQLite and
MariaDB × FS/MinIO combinations on GitHub-hosted runners. Capacity stages use
the declared 100–2,000 RPS targets and record actual throughput, percentiles,
errors and runtime metrics. A passing short stage is a candidate for the
15-minute `release-peak` and 2-hour `release-endurance` profiles. Supply the
per-backend confirmed target map explicitly; endurance runs at 80%.

`Core real storage baseline comparison` takes a target RPS map and duration.
It verifies matching workload source apart from module import paths,
builds the `v2.0.1` archive and checkout with test-only SQL instrumentation,
then runs three alternating pairs against fresh resources at the same offered
rate and deterministic mixed operation sequence. A median regression above 5%
in throughput, p95 or p99 triggers three new pairs. A repeated regression fails
the job. Reports contain SQL, lock, CPU and RSS observations. PostgreSQL lock
samples can miss short waits; MariaDB counters cover its dedicated server.
SQLite writer acquisition metrics include uncontended acquisitions. The Go
comparison measures direct capabilities and includes scheduling delay, while
JMeter measures HTTP. Results from these two harnesses are not interchangeable.
The workflow does not promote releases automatically.

## Core v3 operation mixes

Use the bounded `calibration` profile to find a candidate sustainable rate
before the release runs. It tests 25–1,200 RPS in 60-second steps, stopping
at the first SLO violation, runtime error or generator abort. A failed
calibration exits nonzero and retains the failed stage in its report.
The highest passing target is a candidate for this host and workload, not
an intrinsic maximum. Confirm it with `release-peak` for 15 minutes and
`release-endurance` for two hours at 80% using the same workload and backend.
Use `--calibration-rates 300,325,350,375,400,425` to refine a measured
interval. Rates must increase, stay within 1–1,200 and contain at most 20 stages.

```sh
python3 tests/load/run.py --profile calibration --workload balanced \
  --backend sqlite-fs --jmeter "$JMETER" --no-html --max-requests 500000
```

Use `--workload balanced|read-heavy|write-heavy|cdn` with run.py or real-matrix.py.
Balanced is the default benchmark mix. The weights in datasets/workloads.json
are percentages in this order: ModuleData reads, ModuleData writes, sessions
and authorization, Coordinator, cache, files, atomic counters. Individual
operations can be isolated with `run.py --operation NAME`. Use
`--operation hot-counter` for the single-key counter workload. Atomic-counter
uses 64 keys. The JMeter sampler randomly selects from the weighted list, so
observed shares vary. Reports include the selected workload.

## SQLite shard scaling

The opt-in direct-routing experiment compares 1, 2, 4, 8, 16 and 32
SQLite files with 16 workers. Select a fixed total of 32 pool connections
with `CORE_QA_SCALE_BUDGET=total` or four connections per shard with
`CORE_QA_SCALE_BUDGET=per-shard`. Each configuration runs three
10-second rounds of approximately 80% reads
and 20% CAS writes. It reports throughput, bounded latency histograms and
process CPU, then verifies every final revision. The catalog is a separate
file. This measures the routing and SQL layers without HTTP or the public
runtime resource manager.

Set `TMPDIR` to a new private disposable directory on the desired filesystem.
Run without the race detector for performance measurements.

```sh
CORE_QA_SCALE_RUN_ID="$(python3 -c 'import secrets; print(secrets.token_hex(16))')" \
  CORE_QA_SCALE_BUDGET=total GOMAXPROCS=2 \
  python3 tests/run.py e2e --package ./infrastructure/db/repositories \
  --run '^TestSQLiteShardScale$' --verbose
```

## Sharded runtime and diagnostics

The HTTP harness can place the load engine's records and counters across
SQLite files. The system database still owns identity, files and Coordinator
state. The files are not independent physical disks. Report actual device
identities separately before making physical scaling claims.

```sh
python3 tests/load/run.py --profile calibration --calibration-rates 300,450,600 \
  --backend sqlite-fs --sqlite-shards 4 --sqlite-shard-budget total \
  --resource-slots 24 --db-connections 128 --jmeter "$JMETER" --no-html
```

With `total`, the connection budget is divided across files. With
`per-shard`, each file receives the stated connection budget. Every pool
must cover the resource slots and pinned connections. Both modes share the
same Core process and CPU budget. `--pinned-connections` explicitly sets the
pinned lane budget. A comparison with `profile-real.py --compare-observe`
retains diagnostic output even when its comparison gate fails. The gate
result remains recorded as failed.

`profile-real.py --candidate-only --windows --contention-profiles` collects
CPU, mutex and block profiles plus one-second runtime, admission and SQL
counter snapshots. Use explicit shard and resource flags as above. Profiling
adds overhead and is separate from release measurements. SQL call duration
covers driver execution until return, excluding pool acquisition and row
consumption. SQLite commit, writer acquisition and database/sql pool waits
are recorded separately. PostgreSQL pool wait is unavailable in this harness.
Missing OS or pool measurements cannot establish a physical bottleneck.

## Runtime diagnosis

Use `--runtime-profiles` with `run.py` or `real-matrix.py` to capture Go CPU,
heap, mutex, block and goroutine profiles in the run report. In the Core real
storage workflow, enable `runtime_profiles` for the same diagnostic. Inspect
with `go tool pprof -top <profile.pprof>`. Profiling changes overhead, so
confirm performance gates in separate unprofiled runs. Profiles cover the Go
harness process and exclude database and JMeter processes.

### Two-device SQLite load tests

For an explicitly provisioned private disposable directory on a second device,
pass `--sqlite-shards 2` (or 4/8), `--sqlite-shard-budget total|per-shard`
and `--sqlite-shard-root /absolute/private/directory`. The runner creates
and removes only a unique run-scoped child of that directory. Odd-numbered
shards use the second filesystem, and the system and even shards use the
normal scratch filesystem. Verify actual device identities independently.
