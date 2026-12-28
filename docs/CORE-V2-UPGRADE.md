# Offline upgrade from Core v2.0.1

`core-v2-upgrade` reads the sealed v2.0.1 database and writes a separately
initialized, empty v3 database. The source remains authoritative until the
operator explicitly switches the application. Stop all writers and isolate the
destination from runtimes before starting. Keep a backup of both source database
and object storage. Do not start v3 against a quarantined destination.

Initialize the destination using `core-db-init` according to
[PERSISTENCE-OPERATIONS.md](PERSISTENCE-OPERATIONS.md). Supply database and store
configuration through environment variables. The source database endpoint uses
the same JSON shape as `core-offline`. Store configuration uses the same shape
as `core-object-copy`. The targets variable is a JSON array with `id`,
`failure_domain` and `store` for every required v3 copy. Use the actual target
IDs and independent failure domains from the v3 configuration. Verify physical
independence with the infrastructure operator.

```sh
go run ./cmd/core-v2-upgrade \
  -source-db-env V2_DB -destination-db-env V3_DB \
  -source-store-env V2_STORE -targets-env V3_TARGETS \
  -min-copies 2 -block-bytes 1048576 -max-blocks 1048576 \
  -mode plan -confirm-offline -timeout 2h
```

Review the plan, then repeat with `-mode copy`. Planning reads and hashes source
objects and checks existing destination objects without writing. Copying verifies
every target, computes block hashes, preserves database IDs and revisions, and
removes the destination quarantine marker only after verification and commit.
Staged objects are copied and verified as well. A failed or interrupted copy can
leave verified objects in the destination and a quarantined database. Preserve
both for inspection and use a newly initialized destination for another attempt.
The command never deletes source or destination objects.

The upgrade rejects live coordinator leases and non-ready objects. Reconcile
these using v2 before stopping it. Queued and running workflows are rejected by
default. Completed workflow and idempotency records copy unchanged.

For active workflows, the operator may supply `-workflow-adoption-env NAME` with
a JSON object containing `target_fingerprint` and `operations`. The fingerprint
must be the exact lowercase SHA-256 Coordinator runtime fingerprint from the
fully composed target v3 application. Obtain it from an isolated, initialized
instance with the same configuration and operation registry as the intended
target. Do not start that instance against the quarantined destination.

Each operation entry has `class`, `operation` and integer `version`. Include
only contracts whose payload, results, side effects, idempotency and dependency
semantics have been verified identical in v2 and v3. This is an operator
attestation, and the tool does not convert payloads. Unknown contracts, exhausted
attempts or inconsistent epochs are rejected. After copy verification, adoption
advances the epoch, fences running tasks, clears old leases and queues them for
the target runtime. Review the plan before copying. The source remains unchanged.

Do not switch to v3 until application configuration, placement, permissions,
session behavior and required replica policy have been validated. Once v3
accepts writes, returning to the old source requires reconciliation.
