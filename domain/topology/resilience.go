package topology

import (
	"context"
	"errors"
	"time"
)

var ErrPlacementProof = errors.New("required physical placement guarantees are not verified")

type ResilienceProfile string

const (
	Standalone ResilienceProfile = "standalone"
	MultiDisk  ResilienceProfile = "multi-disk"
	MultiNode  ResilienceProfile = "multi-node"
	MultiZone  ResilienceProfile = "multi-zone"
)

// Resource identifies a logical durable resource, not a connection string.
type Resource struct{ Kind, ID, Identity string }

// Copy is an infrastructure-attested durable copy. Disk IDs are local to Node.
type Copy struct {
	Disk, Node, Zone     string
	Durable, Synchronous bool
}

// PlacementProof must be issued by a trusted infrastructure adapter. A writable
// primary is accepted only when the adapter verifies an externally enforced
// write fence and the required synchronous durability policy.
type PlacementProof struct {
	Resource    Resource
	Generation  uint64
	ValidUntil  time.Time
	WriteFenced bool
	Copies      []Copy
}

type PlacementVerifier interface {
	VerifyPlacement(context.Context, Resource) (PlacementProof, error)
}
