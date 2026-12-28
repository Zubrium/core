package resilience

import (
	"context"
	"sync"
	"time"

	"github.com/Zubrium/core/v3/domain/topology"
)

// Guard caches a bounded attestation. The verifier must attest a server-side
// fence that remains enforced for the proof's validity period.
type Guard struct {
	profile   topology.ResilienceProfile
	resources []topology.Resource
	verifier  topology.PlacementVerifier
	gate      chan struct{}
	mu        sync.Mutex
	until     time.Time
}

func NewGuard(ctx context.Context, profile topology.ResilienceProfile, resources []topology.Resource, verifier topology.PlacementVerifier) (*Guard, error) {
	g := &Guard{profile: profile, resources: append([]topology.Resource(nil), resources...), verifier: verifier, gate: make(chan struct{}, 1)}
	until, err := Validate(ctx, profile, resources, verifier, time.Now())
	if err != nil {
		return nil, err
	}
	g.until = until
	return g, nil
}

func (g *Guard) Check(ctx context.Context) error {
	if g == nil || ctx == nil {
		return topology.ErrPlacementProof
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if g.profile == topology.Standalone {
		return nil
	}
	g.mu.Lock()
	valid := time.Now().Before(g.until)
	g.mu.Unlock()
	if valid {
		return nil
	}
	select {
	case g.gate <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-g.gate }()
	g.mu.Lock()
	valid = time.Now().Before(g.until)
	g.mu.Unlock()
	if valid {
		return nil
	}
	until, err := Validate(ctx, g.profile, g.resources, g.verifier, time.Now())
	if err != nil || !time.Now().Before(until) {
		return topology.ErrPlacementProof
	}
	g.mu.Lock()
	g.until = until
	g.mu.Unlock()
	return nil
}
