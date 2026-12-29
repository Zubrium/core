# PostgreSQL/FS smoke: Coordinator heartbeat failure

[GitHub Actions run 52398015557, attempt 1](https://github.com/Zubrium/core/actions/runs/52398015557), commit `fd0ef86`: 3/4 load jobs passed; `postgres-fs` failed. The runner was Linux x64, 4 logical CPUs; fixture settings were 3 resource slots, 12 PostgreSQL connections, 6-second instance lease and 1-second heartbeat interval.

| Observation | Evidence and scope |
|---|---|
| Fatal cause reported | Metrics first show `coordinator: Coordinator instance: instance heartbeat: deadline exceeded` at 22:24:14.655 UTC. |
| Timing | Fault-stage JMeter starts at 22:24:19.494 UTC. The fatal event therefore preceded fault injection, despite the harness message `during fault recovery`. |
| Concurrent failures | In the preceding normal-load interval, JMeter recorded HTTP 503 across reads, writes, sessions and workflows. A later cache listener reported unexpected EOF. |
| Resource admission | Sampled critical-lane rejection count was zero; PostgreSQL activity observer reported five runtime connections against configured pool maximum 12. Neither metric proves absence of DB-level lock waits or pool acquisition delay. |
| PostgreSQL log | At 22:24:15 a statement checking the Coordinator instance lease was cancelled on request. The captured log does not identify its wait reason or earlier heartbeat attempts. |
| Follow-up | Attempt 2 reruns the failed job on the same commit; no result is assumed until completion. |

The evidence confirms the heartbeat deadline and its timing, not the underlying cause of the delay. A six-second lease cannot safely be treated as valid after its last confirmed deadline. Do not mask the failure or extend the lease without a demonstrated cause and regression test.

Follow-up instrumentation adds aggregate PostgreSQL activity counts for active
sessions, lock waits, I/O waits, idle transactions and oldest transaction age.
It exposes neither SQL text nor individual connection identifiers, and marks
an unavailable query explicitly. The local fixture tests passed with `go test
-race -tags=core_load_harness,core_test_sources ./tests/load/fixture`; load
tool `go vet` and 16 Python unit tests also passed. The PostgreSQL CI workload
must still verify the query against a real server; this instrumentation does
not itself establish the cause of the earlier failure.

Attempt 2 completed successfully for the previously failed `postgres-fs` job:
restart and PostgreSQL-outage seed/replay checks passed, fault-phase traffic was
8,630 requests with zero reported errors, and `coordinator_fatal` was 0. The
observer did record one cache invalidation listener disconnect during the
injected outage. This successful repeat does not explain attempt 1 or prove a
fix; both attempts remain relevant evidence.

On [run 52411770497](https://github.com/Zubrium/core/actions/runs/52411770497)
(commit `73ff0f5`), the load matrix passed 4/4. PostgreSQL/FS reported all
five new aggregate activity fields in 63/63 samples; maximum sampled lock
waits and I/O waits were 0, maximum idle transactions 2, and maximum observed
transaction age 2 ms. There was no Coordinator fatal event in that run. These
two-second samples do not explain or rule out transient waits in attempt 1.

A separate controlled PostgreSQL row-lock experiment has been added as
`TestDisposablePostgresHeartbeatRowLockRecovery`. CI provisions the dedicated
database `zubrium_core_qa_heartbeat_ci` in its disposable PostgreSQL service.
The local command discovered the test but **skipped** it because the database
was not configured; PostgreSQL execution and outcome remain pending CI. This
experiment tests a possible mechanism and does not establish that it caused the
original smoke failure.

The fixture subsequently added separate lightweight-lock and active-client-wait
counts, and included aborted idle transactions in the idle count. Local
`go test -race -tags=core_load_harness,core_test_sources ./tests/load/fixture`,
load-tool `go vet`, and 16 Python unit tests passed. Real-PostgreSQL validation
of these two additional fields remains pending the next CI run.

Two independent PostgreSQL/FS smoke repeats on `14db1f2` completed on
[run 52412292723](https://github.com/Zubrium/core/actions/runs/52412292723)
and [run 52412296261](https://github.com/Zubrium/core/actions/runs/52412296261).
Their ordinary stages completed 2,596 and 2,680 samples with zero errors;
fault-phase restart and outage seed/replay checks passed, and neither run
reported a Coordinator fatal event. Each reported one listener disconnect
during the injected outage. All five activity aggregates were present in
64/64 samples in each run; maximum sampled lock waits were 0 and I/O waits 1.
The samples are observational, do not prove the absence of brief waits, and
do not establish the cause of the earlier failure. Downloaded scratch data was
removed and its absence verified.
