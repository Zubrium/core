//go:build core_test_sources

package resilience

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/domain/topology"
)

type proofAdapter struct {
	copies []topology.Copy
	until  time.Time
	fenced bool
	err    error
}

func (a *proofAdapter) VerifyPlacement(_ context.Context, r topology.Resource) (topology.PlacementProof, error) {
	return topology.PlacementProof{Resource: r, Generation: 1, ValidUntil: a.until, WriteFenced: a.fenced, Copies: a.copies}, a.err
}

func TestPhysicalPlacementRequiresIndependentSynchronousCopies(t *testing.T) {
	now := time.Now()
	resources := []topology.Resource{{Kind: "database", ID: "system", Identity: "db-config"}, {Kind: "files", ID: "primary", Identity: "files-config"}}
	a := &proofAdapter{until: now.Add(time.Hour), fenced: true, copies: []topology.Copy{
		{Disk: "d1", Node: "n1", Zone: "z1", Durable: true, Synchronous: true},
		{Disk: "d2", Node: "n1", Zone: "z1", Durable: true, Synchronous: true},
	}}
	ctx := context.Background()
	if _, err := Validate(ctx, topology.MultiDisk, resources, a, now); err != nil {
		t.Fatal(err)
	}
	for _, profile := range []topology.ResilienceProfile{topology.MultiNode, topology.MultiZone} {
		if _, err := Validate(ctx, profile, resources, a, now); !errors.Is(err, topology.ErrPlacementProof) {
			t.Fatalf("%s: %v", profile, err)
		}
	}
	a.copies[1].Node = "n2"
	if _, err := Validate(ctx, topology.MultiNode, resources, a, now); err != nil {
		t.Fatal(err)
	}
	if _, err := Validate(ctx, topology.MultiZone, resources, a, now); err == nil {
		t.Fatal("same zone accepted")
	}
	a.copies[1].Zone = "z2"
	if _, err := Validate(ctx, topology.MultiZone, resources, a, now); err != nil {
		t.Fatal(err)
	}
	a.copies[1].Synchronous = false
	if _, err := Validate(ctx, topology.MultiZone, resources, a, now); err == nil {
		t.Fatal("asynchronous copy accepted")
	}
	a.copies[1].Synchronous = true
	a.fenced = false
	if _, err := Validate(ctx, topology.MultiZone, resources, a, now); err == nil {
		t.Fatal("unfenced primary accepted")
	}
	a.fenced = true
	a.until = now
	if _, err := Validate(ctx, topology.MultiZone, resources, a, now); err == nil {
		t.Fatal("expired proof accepted")
	}
	a.until = now.Add(time.Hour)
	a.err = errors.New("adapter down")
	if _, err := Validate(ctx, topology.MultiZone, resources, a, now); err == nil {
		t.Fatal("unavailable adapter accepted")
	}
	if _, err := Validate(ctx, topology.MultiZone, resources, nil, now); err == nil {
		t.Fatal("missing adapter accepted")
	}
}

func TestGuardStopsAfterProofExpires(t *testing.T) {
	a := &proofAdapter{until: time.Now().Add(20 * time.Millisecond), fenced: true, copies: []topology.Copy{
		{Disk: "a", Node: "n", Durable: true, Synchronous: true}, {Disk: "b", Node: "n", Durable: true, Synchronous: true},
	}}
	g, err := NewGuard(context.Background(), topology.MultiDisk, []topology.Resource{{Kind: "database", ID: "system", Identity: "db-config"}}, a)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(30 * time.Millisecond)
	if err = g.Check(context.Background()); !errors.Is(err, topology.ErrPlacementProof) {
		t.Fatalf("expired: %v", err)
	}
}

type selectiveProof struct {
	failed string
	until  time.Time
}

func (a *selectiveProof) VerifyPlacement(_ context.Context, r topology.Resource) (topology.PlacementProof, error) {
	if r.ID == a.failed {
		return topology.PlacementProof{}, errors.New("resource unavailable")
	}
	return topology.PlacementProof{Resource: r, Generation: 1, WriteFenced: true, ValidUntil: a.until, Copies: []topology.Copy{
		{Disk: "a", Node: "n", Durable: true, Synchronous: true}, {Disk: "b", Node: "n", Durable: true, Synchronous: true},
	}}, nil
}

func TestResourceGuardIsolatesPlacementFailure(t *testing.T) {
	ctx := context.Background()
	a := &selectiveProof{until: time.Now().Add(20 * time.Millisecond)}
	first := topology.Resource{Kind: "database", ID: "one", Identity: "one-config"}
	second := topology.Resource{Kind: "database", ID: "two", Identity: "two-config"}
	g, err := NewGuard(ctx, topology.MultiDisk, []topology.Resource{first, second}, a)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(30 * time.Millisecond)
	a.failed = "one"
	a.until = time.Now().Add(time.Hour)
	if err = g.ForResource(first).Check(ctx); !errors.Is(err, topology.ErrPlacementProof) {
		t.Fatalf("failed resource: %v", err)
	}
	if err = g.ForResource(second).Check(ctx); err != nil {
		t.Fatalf("independent resource: %v", err)
	}
	third := topology.Resource{Kind: "database", ID: "three", Identity: "three-config"}
	if err = g.AddResource(ctx, third); err != nil {
		t.Fatalf("independent registration: %v", err)
	}
	bound := g.ForResource(third)
	if err = g.RemoveResource(ctx, third); err != nil {
		t.Fatal(err)
	}
	if err = bound.Check(ctx); !errors.Is(err, topology.ErrPlacementProof) {
		t.Fatalf("removed resource: %v", err)
	}
}

func TestPhysicalPlacementRejectsContradictoryFailureDomains(t *testing.T) {
	now := time.Now()
	resource := []topology.Resource{{Kind: "database", ID: "system", Identity: "db-config"}}
	for name, copies := range map[string][]topology.Copy{
		"one node in two zones": {
			{Disk: "a", Node: "n1", Zone: "z1", Durable: true, Synchronous: true},
			{Disk: "b", Node: "n1", Zone: "z2", Durable: true, Synchronous: true},
			{Disk: "c", Node: "n2", Zone: "z1", Durable: true, Synchronous: true},
		},
		"conflicting disk": {
			{Disk: "a", Node: "n1", Zone: "z1", Durable: true, Synchronous: true},
			{Disk: "a", Node: "n1", Zone: "z2", Durable: true, Synchronous: true},
			{Disk: "b", Node: "n2", Zone: "z1", Durable: true, Synchronous: true},
		},
		"missing zone": {
			{Disk: "a", Node: "n1", Zone: "z1", Durable: true, Synchronous: true},
			{Disk: "b", Node: "n2", Zone: "z2", Durable: true, Synchronous: true},
			{Disk: "c", Node: "n3", Durable: true, Synchronous: true},
		},
	} {
		t.Run(name, func(t *testing.T) {
			a := &proofAdapter{until: now.Add(time.Hour), fenced: true, copies: copies}
			if _, err := Validate(t.Context(), topology.MultiZone, resource, a, now); !errors.Is(err, topology.ErrPlacementProof) {
				t.Fatalf("contradictory proof accepted: %v", err)
			}
		})
	}
}

func TestPhysicalPlacementHonorsCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	now := time.Now()
	a := &proofAdapter{until: now.Add(time.Hour), fenced: true, copies: []topology.Copy{
		{Disk: "a", Node: "n", Durable: true, Synchronous: true},
		{Disk: "b", Node: "n", Durable: true, Synchronous: true},
	}}
	_, err := Validate(ctx, topology.MultiDisk, []topology.Resource{{Kind: "database", ID: "system", Identity: "db-config"}}, a, now)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled validation: %v", err)
	}
}

type placementProbe func(topology.Resource) topology.PlacementProof

func (p placementProbe) VerifyPlacement(_ context.Context, r topology.Resource) (topology.PlacementProof, error) {
	return p(r), nil
}

func TestPlacementMustStillBeValidAtInstallation(t *testing.T) {
	db := topology.Resource{Kind: "database", ID: "one", Identity: "a"}
	files := topology.Resource{Kind: "files", ID: "two", Identity: "b"}
	probe := placementProbe(func(r topology.Resource) topology.PlacementProof {
		until := time.Now().Add(time.Hour)
		if r == files {
			until = time.Now()
			time.Sleep(time.Millisecond)
		}
		return topology.PlacementProof{Resource: r, Generation: 1, WriteFenced: true, ValidUntil: until, Copies: []topology.Copy{
			{Disk: "a", Node: "n1", Zone: "z1", Durable: true, Synchronous: true},
			{Disk: "b", Node: "n2", Zone: "z2", Durable: true, Synchronous: true},
		}}
	})
	if _, err := NewGuard(t.Context(), topology.MultiZone, []topology.Resource{db, files}, probe); !errors.Is(err, topology.ErrPlacementProof) {
		t.Errorf("startup accepted expired proof: %v", err)
	}
	g, err := NewGuard(t.Context(), topology.MultiZone, []topology.Resource{db}, probe)
	if err != nil {
		t.Fatal(err)
	}
	if err = g.AddResource(t.Context(), files); !errors.Is(err, topology.ErrPlacementProof) {
		t.Errorf("registration accepted expired proof: %v", err)
	}
	contradiction := placementProbe(func(r topology.Resource) topology.PlacementProof {
		p := probe(db)
		p.Resource = r
		if r == files {
			p.Copies[0].Zone = "z3"
		}
		return p
	})
	if _, err := NewGuard(t.Context(), topology.MultiZone, []topology.Resource{db, files}, contradiction); !errors.Is(err, topology.ErrPlacementProof) {
		t.Errorf("inconsistent node zones accepted: %v", err)
	}
}
