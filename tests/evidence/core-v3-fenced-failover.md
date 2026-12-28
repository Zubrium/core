# PostgreSQL fenced failover

Run `tests/replica/postgres-failover.sh` on macOS with OrbStack and the
preinstalled postgres:16-alpine image. Run ID 1491d95d0abb.

The disposable primary and streaming standby used ports 53438 and 53439.
The controller waited for a committed row to replay, stopped the old primary,
promoted the standby and exposed a new trusted generation. The test rejected
the old transaction, verified the committed row and absence of the uncommitted
row, and wrote to the new primary.

Result: 1/1 passed. Both containers, both volumes, the network and temporary
directory were verified absent after cleanup. This tests Core's generation
handling with a controlled fence. It does not validate a production discovery
adapter or multi-zone infrastructure.
