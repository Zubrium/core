# Controlled PostgreSQL failover across two hosts

Base runtime `8da64f4`. The test controller ran on macOS with a native
PostgreSQL 16.16 standby on the external SSD. The primary ran PostgreSQL
16.15 in a new Docker container on the Fedora SSH host. Both were
disposable. Replication was confirmed synchronous with
`synchronous_commit=remote_apply` before starting the probe.

| Input / check | Expected | Actual |
|---|---|---|
| Four writers, 60 stable keys each | All acknowledged rows survive | 240/240 |
| Stop the run-owned primary, promote standby | Old transaction rejected | Rejected |
| Retry writes through the following pool | New primary accepts writes | 212 after promotion, 172 retries |
| Fence start to first acknowledged write | At most 20 s | 6.357375 s |
| Cleanup | Exact run-owned resources absent | Verified independently |

The run used ID `4ab2bb5357bbfdc1`. Its manifest identified
`core-pg-4ab2bb5357bbfdc1-primary`,
`core-pg-4ab2bb5357bbfdc1-data`,
`core-pg-4ab2bb5357bbfdc1-net`, database
`core_qa_replica_4ab2bb5357bbfdc1`, remote directory
`/tmp/core-pg-4ab2bb5357bbfdc1`, and the corresponding private directory
under the external test root. Loopback ports were remote 49987, local
tunnel 52756 and standby 52757. The controller removed its labelled
resources; a separate check confirmed the paths, Docker resources and
local listeners were absent.

Run with an authenticated SSH control socket and explicitly configured
`CORE_TEST_SSH_SOCKET`, `CORE_TEST_SSH_HOST`, `CORE_TEST_PG_BIN`,
`CORE_TEST_PG_CLIENT_BIN`, and `CORE_TEST_EXTERNAL_ROOT`:

```sh
bash tests/replica/postgres-cross-node.sh
```

The controller runs `python3 tests/run.py e2e --package ./infrastructure/db/repositories --run '^TestSQLPrimaryTwoFilesystemsLoadRecovery$' --verbose`.
The original run log SHA-256 was
`229c233e4db2ebe8b5dd1e9b25214e38fc6469b20acb0be371c84d2d09d679cb`.
The log was removed with the isolated run.

This is a controlled process stop with a test resolver and explicit
fencing by the controller. It does not prove power-loss recovery,
production fencing, automatic infrastructure discovery, independent
physical zones, or portability of physical replication between these
different CPU architectures.
