# MariaDB controlled failover

Run `2e5f2912ff06130c` used MariaDB 11.4
`sha256:a106fece95d9c406df814614fb6c7922df0687a04b38810c794223e12758eca0`
on the local container runtime. The checkout was `cf0543d` plus the test
lease adjustment and the resource limits in the controller.
`GOFLAGS=-race bash tests/replica/mariadb-failover.sh` passed 1/1.

| Input | Expected | Observed |
|---|---|---|
| Connect to the read-only replica | Core rejects it as primary | Passed |
| Commit row 1 and leave row 2 uncommitted | Row 1 replays before the old primary stops | Passed |
| Stop the old primary and promote the replica | Stale transaction rejected | Passed |
| Write row 3 through the following pool | Rows 1 and 3 exist, row 2 absent | Passed, 602.6 ms from promotion marker to write |

The controller printed its inventory before resource creation.

| Resource | Name |
|---|---|
| Containers | `core-ma-failover-2e5f2912ff06130c-primary`, `core-ma-failover-2e5f2912ff06130c-standby` |
| Network | `core-ma-failover-2e5f2912ff06130c-net` |
| Volumes | `core-ma-failover-2e5f2912ff06130c-pv`, `core-ma-failover-2e5f2912ff06130c-sv` |
| Database | `qa2e5f2912ff06130c` |
| Loopback ports | 54951, 54952 |
| Private path | `/tmp/core-ma-failover-2e5f2912ff06130c` |

Each container was limited to 0.5 CPU, 384 MiB and 96 PIDs. The controller
verified cleanup. An independent check confirmed no run-labeled containers,
networks or volumes, no private directory and no listeners on either port.
Immediate exclusive port binding initially failed after connections closed.
Both ports accepted reuse and refused connections on recheck.

Replication catch-up was explicitly checked before stopping the old writer.
This single-host test does not establish synchronous MariaDB durability,
automatic infrastructure fencing, or independent failure domains.
