# PostgreSQL two filesystem recovery: 42b97d62c9dbb889

Core base `89ee63f`, with the QA controller updated to require explicit
run resources. PostgreSQL 16.16 ran on the Mac internal and external SSD.
The device IDs were 16777234 and 16777240. Synchronous `remote_apply`
replication was confirmed before the Core test, which ran with `-race`.

| Input | Expected | Actual |
|---|---|---|
| Four writers, 60 stable keys each; stop primary and promote standby | 240 rows, no duplicates, stale transaction rejected | 240/240, 344 retries, 132 acknowledgements after promotion; PASS |
| Cleanup | Both owned directories and listeners absent | Independently verified; PASS |

Preflight: `/private/tmp/core-pg-disks-42b97d62c9dbb889` and
`/Volumes/Data/zubrium-cdn-qa-gkDKDXgs/core-pg-disks-42b97d62c9dbb889`,
loopback ports 25434 and 25435, database `core_qa_replica_42b97d62c9dbb889`.
Fresh credentials were removed with the owned directories. Log SHA-256:
`abac0c46f4be887fb30fa88ce323a0eebc64cd812b20859b53f170725c02def0`.

Run `bash tests/replica/postgres-two-filesystems.sh` with explicit
`CORE_TEST_RUN_ID`, `CORE_TEST_PRIMARY_PORT`, `CORE_TEST_STANDBY_PORT`,
`CORE_TEST_PG_BIN` and `CORE_TEST_EXTERNAL_ROOT` after preflight.
This tests controlled process loss across filesystems, not a physical disk
failure, independent hosts or production fencing.
