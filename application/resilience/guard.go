package resilience

import (
	"context"
	"sync"
	"time"

	"github.com/Zubrium/core/v3/domain/topology"
)

// Guard caches placement attestations independently for each resource.
type Guard struct {
	profile   topology.ResilienceProfile
	verifier  topology.PlacementVerifier
	mu        sync.RWMutex
	resources map[topology.Resource]*attestation
}

type attestation struct {
	gate    chan struct{}
	mu      sync.Mutex
	until   time.Time
	removed bool
}

func NewGuard(ctx context.Context, profile topology.ResilienceProfile, resources []topology.Resource, verifier topology.PlacementVerifier) (*Guard, error) {
	until, err := Validate(ctx, profile, resources, verifier, time.Now())
	if err != nil {
		return nil, err
	}
	g := &Guard{profile: profile, verifier: verifier, resources: make(map[topology.Resource]*attestation)}
	for _, r := range resources {
		g.resources[r] = &attestation{gate: make(chan struct{}, 1), until: until}
	}
	return g, nil
}

// ResourceGuard limits checks to the resource being written.
type ResourceGuard struct {
	guard    *Guard
	resource topology.Resource
}

func (g *Guard) ForResource(r topology.Resource) ResourceGuard { return ResourceGuard{g, r} }
func (b ResourceGuard) Check(ctx context.Context) error {
	return b.guard.checkResource(ctx, b.resource)
}

func (g *Guard) checkResource(ctx context.Context, r topology.Resource) error {
	if g == nil || ctx == nil {
		return topology.ErrPlacementProof
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	g.mu.RLock()
	a := g.resources[r]
	g.mu.RUnlock()
	if a == nil {
		return topology.ErrPlacementProof
	}
	a.mu.Lock()
	valid := !a.removed && (g.profile == topology.Standalone || time.Now().Before(a.until))
	a.mu.Unlock()
	if valid {
		return nil
	}
	select {
	case a.gate <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-a.gate }()
	a.mu.Lock()
	if a.removed {
		a.mu.Unlock()
		return topology.ErrPlacementProof
	}
	valid = g.profile == topology.Standalone || time.Now().Before(a.until)
	a.mu.Unlock()
	if valid {
		return nil
	}
	until, err := Validate(ctx, g.profile, []topology.Resource{r}, g.verifier, time.Now())
	if err != nil || !time.Now().Before(until) {
		return topology.ErrPlacementProof
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.removed {
		return topology.ErrPlacementProof
	}
	a.until = until
	return nil
}

// Check verifies every registered resource. Runtime writes use ForResource.
func (g *Guard) Check(ctx context.Context) error {
	if g == nil || ctx == nil {
		return topology.ErrPlacementProof
	}
	g.mu.RLock()
	rs := make([]topology.Resource, 0, len(g.resources))
	for r := range g.resources {
		rs = append(rs, r)
	}
	g.mu.RUnlock()
	for _, r := range rs {
		if err := g.checkResource(ctx, r); err != nil {
			return err
		}
	}
	return nil
}

func (g *Guard) AddResource(ctx context.Context, r topology.Resource) error {
	if g == nil || ctx == nil || r.Kind == "" || r.ID == "" || r.Identity == "" {
		return topology.ErrPlacementProof
	}
	g.mu.RLock()
	for existing := range g.resources {
		if existing.Kind == r.Kind && existing.ID == r.ID {
			g.mu.RUnlock()
			if existing != r {
				return topology.ErrPlacementProof
			}
			return g.checkResource(ctx, r)
		}
	}
	g.mu.RUnlock()
	until, err := Validate(ctx, g.profile, []topology.Resource{r}, g.verifier, time.Now())
	if err != nil {
		return err
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	for existing := range g.resources {
		if existing.Kind == r.Kind && existing.ID == r.ID {
			if existing != r {
				return topology.ErrPlacementProof
			}
			return nil
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if g.profile != topology.Standalone && !time.Now().Before(until) {
		return topology.ErrPlacementProof
	}
	g.resources[r] = &attestation{gate: make(chan struct{}, 1), until: until}
	return nil
}

func (g *Guard) RemoveResource(ctx context.Context, r topology.Resource) error {
	if g == nil || ctx == nil {
		return topology.ErrPlacementProof
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	a := g.resources[r]
	if a == nil {
		return topology.ErrPlacementProof
	}
	a.mu.Lock()
	a.removed = true
	a.mu.Unlock()
	delete(g.resources, r)
	return nil
}
