package topology

import "context"

// ReplicaVerifier binds a configured endpoint to the authoritative database
// resource. Implementations must verify cluster identity, not just hostname.
type ReplicaVerifier interface {
	VerifyReplica(context.Context, Resource, string) error
}
