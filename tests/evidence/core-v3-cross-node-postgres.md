# Cross-node PostgreSQL fenced failover

Run `867ee16d929a` used the Core checkout at `cf0543d` with the test-only
lease adjustment in `primary_failover_test.go`. Test source SHA-256
`315f968e6cae606ba3c4add8ca4ae85ca58ac32dc1eb14283789f507d60b6b00`.
The primary ran on the local Mac container runtime and the standby on the
separate server. Both used preinstalled PostgreSQL 16 Alpine images.
The [preflight manifest](core-v3-cross-pg-preflight.txt) lists resource
names, image digests, ports and limits. No existing service was stopped.

| Input | Expected | Observed |
|---|---|---|
| Stream a base backup to the remote standby | Standby starts in recovery | Passed |
| Set `synchronous_commit=remote_apply` and require the standby | Replication reports `sync` | Passed |
| Commit row 1 and leave row 2 uncommitted, then stop only the test primary | Promotion rejects the old transaction | Passed |
| Read and write through the Core following pool after promotion | Row 1 exists, row 2 absent, new write succeeds | Passed |

Core test 1/1 passed in 4.72 s under the race detector. The controller invoked
`GOFLAGS=-race python3 tests/run.py e2e --package ./infrastructure/db/repositories --run '^TestSQLPrimaryFencedFailover$' --verbose`
with disposable connection URLs and a private marker directory. The controller
used `pg_basebackup`, synchronous replication, a run-specific SSH tunnel,
`docker stop` on the labeled primary and `pg_ctl promote` on the labeled
standby. A 5 s promoted test lease accommodates remote connection setup.
The initial 500 ms lease remains in the test to exercise stale transaction
rejection. Earlier attempts and their causes are listed in the manifest.

Cleanup checked exact labeled containers, networks and volumes on both hosts,
removed the marked remote directory, terminated its proxy, canceled the
forwards and closed the SSH master. Local ports and the marked local directory
were checked absent. The initial independent remote cleanup verification command
used an invalid Docker format after the SSH forward was canceled, so remote
port rebinding was not independently verified. The controller itself verified
the named remote resources absent.

This is a controlled process fence across two hosts. It does not establish
production fencing or discovery, disk or power failure recovery, independent
zone placement, or dedicated capacity. The test resolver supplies the trusted
generation; deployment-specific adapter acceptance remains open.
