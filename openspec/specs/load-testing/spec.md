## Purpose

Определяет действующие требования и границы контракта «Core load testing».

## Детальные требования

### Core load testing

#### Scope and boundaries

Load tooling lives under `tests/load/` and is excluded from normal Core builds.
JMeter drives a loopback-only, authenticated test harness that calls the
public `presentation` API. It does not expose a production HTTP API. Go
benchmarks call the same fixture directly and measure library operations
without HTTP. Both use fresh synthetic identities, records and objects.

The fixture owns its temporary SQLite and filesystem paths. PostgreSQL and
real S3 require separately provisioned disposable resources, with names bound
to the explicit run ID. It refuses non-loopback PostgreSQL and unscoped names.
It never drops databases or buckets. The S3 mock is an in-process test
endpoint. Real S3 is an explicit opt-in. Credentials are supplied through the
environment and never written to reports.

#### Workloads

Independent operations cover authentication, sessions, authorization, file
read/write, staged uploads, module reads and CAS, cached reads and durable
workflow submission/completion. Each operation checks its result and cleans
up the records it creates when the API permits. The fixture retains durable
workflow history until the disposable environment is removed.

Profiles cover smoke, baseline, stepped stress, spike and soak. Soak supports
one hour and explicit 4–24 hour runs. User counts and durations are configurable.
Baseline measurements are recorded before setting deployment-specific SLOs.
An explicit SLO file can enforce p95, p99, error rate and minimum throughput.
A missing baseline or SLO is reported as observational, never as an SLO pass.

#### Failure and measurement

Failure checks exercise SQLite writer contention, runtime restart, replay of
idempotent requests and temporary storage unavailability where the selected
backend supports controlled injection. Fault checks run separately from normal
latency gates. Runtime errors and recovery are recorded.
Any runtime error in the normal phase fails the run. Explicit request and
free-space limits stop load generation. Large runs may omit HTML while
retaining CSV and JSON reports.

Capture JMeter CSV and HTML, machine-readable summaries, baseline comparisons,
process memory, goroutines, CPU and cache counters, plus workflow queue and
completion counts. Metrics unavailable through the public API are marked
unavailable. External PostgreSQL pool and lease metrics require a separately
configured observer.

#### Execution

Run short SQLite smoke in CI with disposable storage. Full profiles are
manual or scheduled. A dedicated SSH host may run the same runner from an
explicit checkout; the runner verifies the remote commit before execution.
The JMeter CLI is used for load. Reports are ignored by Git. Never point the
harness at a production resource or expose its listener publicly.

#### Real storage recovery

The opt-in real-storage recovery profile runs smoke and an independent 90 s
traffic window on all six disposable combinations. Restart the fixture,
hold the SQLite writer or interrupt loopback PostgreSQL/MariaDB connections,
and interrupt object requests on MinIO. Require failure during injection,
successful retry after restoration, identical file ID on replay, readable
seed bytes and module data, and no fatal runtime event. Record traffic errors
separately. Never direct a fault proxy to a production endpoint.

For MinIO also inject 150 ms latency before forwarding PUT requests. Require
a delayed successful write, replay with the same ID at normal speed and
the usual post-fault probes. On Linux sample the fixture process RSS
independently of the generator, alongside Go GC and mutex wait counters.

Following the last capacity stage (including a controlled overload abort),
allow five seconds to drain, then verify the seed record, seed file, same-key
replay and a new workflow without restarting Core. Preserve failed load stages
as failures regardless of the recovery result. Missing or failed recovery
checks cannot pass the capacity run.

For rate-controlled stages emit a flushed progress line each minute with
elapsed and planned seconds, completed samples, errors, newly observed
samples and time since the last complete JTL row. A live process with no
new rows must be distinguishable from a progressing generator. Print abort
reasons immediately. Never print raw sample data, credentials or URLs.

#### SQLite service-time attribution

The optional SQLite timing overlay instruments the disposable test binary
only. Time single-writer admission separately from transaction begin, Exec,
commit, and object writes. Include file and directory sync in FS reports.
Collect count, total duration, maximum and counts exceeding 10/100/250 ms
under fixed names, without SQL text, file names or credentials. Capture
samples alongside resource-class waits and JMeter response times. Treat
nested measurements as overlapping. A slow commit is not proof of disk
latency. Keep WAL, FULL synchronous and the existing queue bounds unchanged.
Require populated probes for the selected backend before reporting success.

#### SQL plan and pool checks

On fresh Atlas CI services seed 1,000 records in one scope. Check primary
index access for exact lookup and the next 50 keys, without an extra sort,
on PostgreSQL and MariaDB alongside SQLite. Roll back test inserts.
For real diagnostic workloads sample the runtime pool, excluding the
observer connection. Record pool acquisition waits, ready queue age and
expired leases separately from application admission. Pool counters are
per runtime and reset at restart.

## Requirements

### Requirement: Core load testing

Система MUST обеспечивать следующее поведение: Отчёт отделяет ошибки от успешных операций и содержит измерения задержек и пропускной способности. Полный контракт и ограничения приведены в разделе «Детальные требования».

#### Scenario: Проверка контракта

- **WHEN** Запускается нагрузочный профиль с отказами
- **THEN** Отчёт отделяет ошибки от успешных операций и содержит измерения задержек и пропускной способности
