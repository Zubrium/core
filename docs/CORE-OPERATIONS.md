# Core deployment and database operations

Core schema DDL lives in the Core module’s [Atlas histories](../migrations/history). The host pins its deployed version in its own go.mod. Core uses the Atlas Go executor for SQLite and the pinned Atlas CLI `v1.3.0` for server databases. See [offline persistence operations](PERSISTENCE-OPERATIONS.md).

## PostgreSQL identities

Use a new, empty PostgreSQL database for the target Core schema. The migration login and runtime login must be separate identities pointing to the same server, port and database. Pass credentials through the configured environment variables; do not store credentials in profile YAML or example configs.

Before migration, an operator provisions a `NOLOGIN` grant role named `zubrium_core_runtime` and a non-superuser runtime login that is a member of that role. The Atlas baseline grants the role `USAGE` on Core schemas and only `SELECT`, `INSERT`, `UPDATE` and `DELETE` on the enumerated Core tables, plus `USAGE` on the data revision sequence. It receives no DDL, Atlas history, `TRUNCATE` or unrelated schema access. Keep role creation in deployment/IaC; application code does not create PostgreSQL roles.

The migration login must be allowed to create the Core schemas, objects and Atlas history. Do not reuse it for runtime queries or grant `CREATEROLE` to the runtime login. Runtime validation rejects superuser/elevated memberships and privileges beyond the approved Core DML boundary.

For MariaDB, provision a separate runtime login for each database or shard.
Initialize the empty database with the Atlas-backed `core-db-init` command
before granting access. Grant table-level SELECT on `atlas_schema_revisions`,
`core_schema_state` and `coordination_transfer_state`, and table-level
SELECT/INSERT/UPDATE/DELETE on the other Core tables. Do not grant schema-wide
or cross-database privileges. The disposable provisioning in
[`real-matrix.py`](../tests/load/real-matrix.py) shows the current inventory.

## Atlas baseline

The following logical group names describe the target persistence contract.
For a deployed release, use its pinned migration history and operational
instructions until the new Core release is explicitly installed.

Each dialect has one initial baseline under `migrations/history/<dialect>/`. See [Atlas migrations](ATLAS-MIGRATIONS.md) for generation and verification. It creates `access`, `files`, `uploads`, `file_index`, `data` and `coordination`, with defaults and constraints in the fresh schema. `atlas.sum` belongs beside the migration. The runtime startup rejects unknown or unmanaged objects before applying the baseline and never resets or converts an existing database.

Runtime Go sources contain no schema `CREATE`, `ALTER`, `DROP` or `GRANT` statements. SQLite applies its history with the Atlas Go executor. Atlas SQL is the only source for tables, indexes, constraints, schemas, sequence and grants. Runtime queries name schemas explicitly; the pool search path is restricted to `pg_catalog`.

One database represents one logical system. SQLite and FS require exclusive ownership of their local resources. `coordination.runtime` stores one non-secret fingerprint and epoch. All replicas must use matching runtime/build configuration. A changed fingerprint cannot join while old instance leases remain active; stop all instances before switching the YAML/build profile.

Access group keys are declared in `core.access_groups`. Initial bootstrap assignments apply only when the administrator is first created; subsequent edits made through the Admin API persist across restart. A removed YAML group is inactive and denies access without deleting prior grants or file memberships; restoring the group restores its saved assignments.

## Capacity and object storage

`max_cached_object_bytes` must fit within `cache_max_bytes`. The runtime pool keeps one connection for PostgreSQL invalidation notifications and reserves two more per configured concurrent streaming upload commit for staged reads and final object writes. The separate migration pool requires at least two connections.

Core selects FS or S3 independently of the database. FS requires a private existing directory and exclusive ownership. S3 requires an explicitly configured privacy policy, multipart limits and conditional object creation. Startup fails closed when privacy cannot be verified. Public reads are an explicit Router capability and do not make the store public.

## HTTP transport

The configured application listener serves HTTP and does not terminate TLS. The example binds to loopback. Non-local deployments must place it on a trusted private network behind an externally managed TLS-terminating proxy, require TLS from clients to that proxy and never treat forwarded headers as authentication evidence.

The public Router listener has no built-in request-rate or IP-based limiter. Do not expose it directly to the internet: the deployer is responsible for placing it behind an external proxy and configuring the required admission controls there. The application neither chooses nor configures that proxy. The Router listener address is an explicit deployment setting and is not restricted to loopback by application validation.

## Disposable verification

Each server integration variable must point to a newly created disposable database under `zubrium_core_qa_*`, provisioned with the required identities. Real S3 tests require a separately owned private bucket under `zubrium-core-qa-*`. Before cleanup, verify each exact resource has no active users and remove only resources recorded for that QA run.
