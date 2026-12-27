//go:build core_test_sources

package routing

import (
	"errors"
	"github.com/Zubrium/core/v3/domain/topology"
	"testing"
)

func TestMigrationRecoveryDecision(t *testing.T) {
	m := topology.Migration{ID: "move", Module: "engine.example", Namespace: "records", Generation: 1, Source: "left", Target: "right", Phase: topology.Fenced}
	catalog := topology.Map{Generation: 1, Policy: topology.Placement{Strategy: topology.Single, Partitions: 1}, Owners: []string{"left"}}
	if a, e := m.Recovery(catalog); e != nil || a != topology.ResolveFence {
		t.Fatalf("%s %v", a, e)
	}
	catalog.Generation = 2
	catalog.Owners[0] = "right"
	if a, e := m.Recovery(catalog); e != nil || a != topology.FinishSwitch {
		t.Fatalf("%s %v", a, e)
	}
	m.Phase = topology.Switched
	if a, e := m.Recovery(catalog); e != nil || a != topology.CleanupSource {
		t.Fatalf("%s %v", a, e)
	}
	catalog.Owners[0] = "other"
	if _, e := m.Recovery(catalog); !errors.Is(e, topology.ErrMigrationState) {
		t.Fatal(e)
	}
}
