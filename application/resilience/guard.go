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
	zones   map[string]string // protected by Guard.mu
}

func NewGuard(ctx context.Context, profile topology.ResilienceProfile, resources []topology.Resource, verifier topology.PlacementVerifier) (*Guard, error) {
	proofs := make(map[topology.Resource]topology.PlacementProof, len(resources))
	_, err := validate(ctx, profile, resources, verifier, time.Now(), proofs)
	if err != nil {
		return nil, err
	}
	g := &Guard{profile: profile, verifier: verifier, resources: make(map[topology.Resource]*attestation)}
	for _, r := range resources {
		proof := proofs[r]
		g.resources[r] = &attestation{gate: make(chan struct{}, 1), until: proof.ValidUntil, zones: proofZones(proof)}
	}
	return g, nil
}

func proofZones(proof topology.PlacementProof) map[string]string {
	zones := make(map[string]string)
	for _, copy := range proof.Copies {
		if copy.Node != "" && copy.Zone != "" {
			zones[copy.Node] = copy.Zone
		}
	}
	return zones
}

// compatibleZones runs with g.mu held. Expired proofs cannot authorize writes
// and do not prevent a new topology from being installed.
func (g *Guard) compatibleZones(resource topology.Resource, zones map[string]string, now time.Time) bool {
	for r, a := range g.resources {
		if r == resource {
			continue
		}
		a.mu.Lock()
		active := !a.removed && now.Before(a.until)
		a.mu.Unlock()
		if !active {
			continue
		}
		for node, zone := range zones {
			if previous, ok := a.zones[node]; ok && previous != zone {
				return false
			}
		}
	}
	return true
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
	proofs := make(map[topology.Resource]topology.PlacementProof, 1)
	until, err := validate(ctx, g.profile, []topology.Resource{r}, g.verifier, time.Now(), proofs)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err != nil || !time.Now().Before(until) {
		return topology.ErrPlacementProof
	}
	zones := proofZones(proofs[r])
	g.mu.Lock()
	defer g.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	now := time.Now()
	if !now.Before(until) || g.resources[r] != a || !g.compatibleZones(r, zones, now) {
		return topology.ErrPlacementProof
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.removed {
		return topology.ErrPlacementProof
	}
	a.until = until
	a.zones = zones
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
	proofs := make(map[topology.Resource]topology.PlacementProof, 1)
	until, err := validate(ctx, g.profile, []topology.Resource{r}, g.verifier, time.Now(), proofs)
	if err != nil {
		return err
	}
	g.mu.Lock()
	for existing := range g.resources {
		if existing.Kind == r.Kind && existing.ID == r.ID {
			g.mu.Unlock()
			if existing != r {
				return topology.ErrPlacementProof
			}
			return g.checkResource(ctx, r)
		}
	}
	defer g.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if g.profile != topology.Standalone && !time.Now().Before(until) {
		return topology.ErrPlacementProof
	}
	zones := proofZones(proofs[r])
	if !g.compatibleZones(r, zones, time.Now()) {
		return topology.ErrPlacementProof
	}
	g.resources[r] = &attestation{gate: make(chan struct{}, 1), until: until, zones: zones}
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
