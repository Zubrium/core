# PostgreSQL cross-node recovery: 9e90a1759302a4c8

Core base `6a338ed`; only the QA controller changed. PostgreSQL 16.15 ran in
an isolated container on Fedora x86_64; PostgreSQL 16.16 ran natively on the
Mac ARM64 external SSD. The client was libpq 18.3. The controller used SSH and
confirmed `synchronous_commit=remote_apply` and a synchronous standby before
starting the Core following-pool test.

| Input | Expected | Actual |
|---|---|---|
| Four writers, 60 stable keys each; stop only the labelled test primary and promote standby | 240 acknowledged rows verified, no duplicates; stale transaction rejected | 240/240, 160 retries, 220 acknowledgements after promotion; PASS |
| Fence to first acknowledgement | <=20 s | 6.725784 s; PASS |
| Cleanup | Exact owned container, network, volume, remote directory, local directory and listeners absent | Independently verified; PASS |

Preflight run `9e90a1759302a4c8` fixed container
`core-pg-9e90a1759302a4c8-primary`, volume
`core-pg-9e90a1759302a4c8-data`, network `core-pg-9e90a1759302a4c8-net`,
database `core_qa_replica_9e90a1759302a4c8`, remote directory
`/tmp/core-pg-9e90a1759302a4c8`, and private local directory
`/Volumes/Data/zubrium-cdn-qa-gkDKDXgs/core-pg-9e90a1759302a4c8`.
Remote and local tunnel port 25432; local standby 25433. The pre-existing image
ID was `sha256:0cefaabd882e42bcb2a2f3dc56d3ce4770560ba62fd7f197f1a2e008fd5731ab`.
The run generated fresh credentials in private files removed at cleanup.

Controller: `bash tests/replica/postgres-cross-node.sh`. Supply
`CORE_TEST_RUN_ID`, `CORE_TEST_LOCAL_PORT`, `CORE_TEST_STANDBY_PORT`,
`CORE_TEST_REMOTE_PORT`, `CORE_TEST_PG_IMAGE`, `CORE_TEST_SSH_SOCKET`,
`CORE_TEST_SSH_HOST`, `CORE_TEST_PG_BIN`, `CORE_TEST_PG_CLIENT_BIN` and
`CORE_TEST_EXTERNAL_ROOT` after preflight. Log SHA-256:
`9656d361da4599e8d0a2db15d3c525c733c1c4991a48954e82c32689b0d62a69`.
The controller runs `python3 tests/run.py e2e --package ./infrastructure/db/repositories --run '^TestSQLPrimaryTwoFilesystemsLoadRecovery$' --verbose`.

This proves controlled loss of the test database process across two hosts.
It does not prove host power loss, production fencing or trusted discovery,
physical MultiZone, or availability of unrelated services during host loss.
