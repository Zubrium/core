# Physical placement proofs

Select a `ResilienceProfile` explicitly. Standalone makes no disk, node or
zone redundancy claim. MultiDisk, MultiNode and MultiZone require a trusted
`PlacementVerifier` supplied by the host. A verifier is an infrastructure
integration, not a set of operator labels.

The verifier receives a logical resource and an identity digest bound to the
exact runtime configuration. It must resolve that identity to the actual
configured resource and verify durable synchronous copies, independent
failure domains, and an externally enforced primary write fence. Return a
short-lived proof with a nonzero topology generation and validity deadline.
Never put the configuration or its secrets into logs. A proof must remain
safe for its validity period even during a topology change. The database or
storage infrastructure must reject stale writers and enforce the promised
synchronous durability.

Core checks every configured database shard and the logical file store before
startup. SQL writes and transaction commits recheck the proof when it expires.
Read-only transactions remain available without a current proof. A failed
verification prevents new writes. Multi-profile built-in file replication
requires at least two acknowledgements.

No provider-specific verifier ships with Core yet. Multi-profile production
acceptance requires a trusted adapter and real independent resources. A
synthetic verifier only tests the validation logic and cannot establish
physical durability.
