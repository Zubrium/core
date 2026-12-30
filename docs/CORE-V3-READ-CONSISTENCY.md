# Scoped read consistency

Ordinary Get and all internal authorization, CAS and workflow operations use the primary. A persistent namespace may explicitly enable AllowReplicaReads. Its owner can call GetWithPolicy for a single key. Strong always reads the primary. ReadYourWrites requires the positive persistent revision returned by a write to that same key. BoundedStaleness requires a positive maximum age.

Server database configuration may supply ReadReplicas with explicit endpoints, a trusted cluster identity verifier, timeout and a separate fallback resource budget. Core opens verified replica pools lazily. It checks the replica role on the connection used for the read. PostgreSQL probes replay time before reading on the same connection. Clock synchronization and verified endpoint identity are required. An idle replica with an old replay timestamp is conservatively excluded. MariaDB supports revision-qualified reads; bounded-staleness reads currently use the primary because no trusted heartbeat proof is available.

An unavailable or insufficiently current replica falls back to the primary within the separate budget. Exhaustion returns overload before the primary read. No replica configuration means non-strong reads are unavailable. Replica verification must establish that an endpoint remains bound to the intended database for the pool lifetime.

Run the isolated PostgreSQL streaming test with `tests/replica/postgres-streaming.sh`. It requires Docker and the already installed postgres:16-alpine image. The script prints unique resource names and ports before startup, labels resources, and removes only matching resources. It pauses replay and verifies revision-qualified fallback and recovery-safe selection.

Lazy replica pool opening is shared by concurrent readers. Each waiting reader
can cancel independently. Shutdown cancels the opening and waits for any
partially returned pool to close. The configured opener must honor its context.
A failed opening does not retain the pool and a later request can retry.

[Replica opening verification](../tests/evidence/core-v3-cancellable-replica-open.md) records the race and PostgreSQL smoke checks.
