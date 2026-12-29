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

## Remote placement authority

Core provides an internal mTLS transport for the signed placement source.
The host mounts the handler on a dedicated TLS listener configured with
`RequireAndVerifyClientCert` and explicit request, response and idle timeouts.
The handler accepts only pinned client certificates and explicitly registered
resources. The client verifies the server name and CA, supplies its own
certificate, bounds responses and connections, and never follows redirects.
Requests contain a resource identity and a fresh 32-byte challenge. The
authority returns the exact signed payload and signature. The existing
`SignedVerifier` validates the signature, challenge, identity, generation and
expiry. Transport authentication does not establish physical durability.

The host must supply a real infrastructure authority implementing
`SignedPlacementSource`. The handler does not generate placement claims or
signatures. The authority must verify placement and fencing independently.
Run the mTLS transport tests and the deployment-specific physical failure
scenarios separately.

## Local filesystem cross-check

For built-in file replication under a non-Standalone profile, startup inspects
the OS device number of each selected local FS target. It rejects a policy
whose minimum acknowledgements cannot be reached even if every distinct
filesystem and every remote target were independent. Directory aliases and
bind mounts of the same filesystem do not count as separate devices. Missing
or inaccessible local directories fail the check. The inspection is supported
on Linux and macOS.

This is a negative check only. Different device numbers do not prove separate
physical disks, nodes or zones. Remote targets and the durability of every
copy still require the signed placement authority.
