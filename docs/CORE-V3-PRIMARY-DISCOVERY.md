# Primary discovery

Database configuration explicitly selects local (SQLite), stable (server address), or dynamic (trusted resolver). Server pools verify writable role and runtime privileges at open. Stable mode relies on the operator's endpoint and external fencing of former primaries.

Dynamic mode requires a PrimaryResolver supplied by the trusted composition root. Its lease must bind the resource identity, endpoint, monotonically increasing generation and expiry. The resolver must verify the endpoint belongs to the intended database and that the old writer is externally fenced before issuing WriteFenced. A writable-role query alone cannot establish that guarantee. No provider-specific discovery adapter is bundled.

Core rejects expired, mismatched and regressing leases. It stops using the previous pool after a generation change, drains references and rejects commits on superseded transactions. It never retries an uncertain write automatically. Notification listeners reconnect when the discovery lease expires. Resolver failures fail closed. Deployment acceptance requires real failover and fencing tests against the selected infrastructure.

For a controlled promotion test, run
`tests/replica/postgres-failover.sh` with the preinstalled postgres:16-alpine
image. It fences the disposable primary by stopping it before promotion.
See [failover evidence](../tests/evidence/core-v3-fenced-failover.md).
