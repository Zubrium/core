# Controlled MariaDB failover across two hosts

Base runtime `8da64f4`. MariaDB 11.4.14 ran on a Fedora host and a
local Docker instance on macOS. The primary's binary log was replicated
asynchronously. The controller waited for the acknowledged test row to
be replayed before stopping the run-owned primary and promoting the
replica. The Core test ran with the Go race detector.

| Input / check | Expected | Actual |
|---|---|---|
| Acknowledged insert before the stop | Present after promotion | 1/1 |
| Uncommitted transaction on the old primary | Commit rejected, no row on promoted primary | Rejected, 0 rows |
| Insert through the following pool | New primary accepts it | 1/1 |
| Fence start to confirmed new write | At most 20 s | 7.459027 s |
| Cleanup | Run-owned resources absent | Independently verified |

Run `869ae34116745fb6` used containers
`core-ma-869ae34116745fb6-primary` and
`core-ma-869ae34116745fb6-standby`, network
`core-ma-869ae34116745fb6-net` and volume
`core-ma-869ae34116745fb6-data` on each host, database
`qa869ae34116745fb6`, remote directory
`/tmp/core-ma-869ae34116745fb6` and a private run directory on the
external SSD. Loopback ports were remote 55985, local tunnel 54212 and
standby 54213. The temporary remote image tags were removed and their
absence verified. The pre-existing local image was retained.

```sh
GOFLAGS=-race bash tests/replica/mariadb-cross-node.sh
```

The controller requires an authenticated SSH control socket, the host
and external test root via `CORE_TEST_SSH_SOCKET`, `CORE_TEST_SSH_HOST`
and `CORE_TEST_EXTERNAL_ROOT`. The original run log SHA-256 was
`76b929449f91da493ba715e3a27396ad121ff12b6beb3e1fca309a3997e6d35c`.
Raw logs were removed with the isolated run.

This is a controlled process stop after observed catch-up. It does not
prove synchronous MariaDB durability, arbitrary crash recovery, an
external production fence, or independent failure zones.
