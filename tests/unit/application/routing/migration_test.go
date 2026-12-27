//go:build core_test_sources

package routing

import (
	"errors"
	"testing"

	"github.com/Zubrium/core/v3/domain/topology"
)

func TestMigrationTransitions(t *testing.T) {
	m := topology.Migration{ID: "move-1", Module: "engine.example", Namespace: "records", Generation: 1, Source: "left", Target: "right", Phase: topology.Copying}
	for _, next := range []topology.MigrationPhase{topology.Fenced, topology.Switched, topology.Finished} {
		var err error
		m, err = m.Advance(next)
		if err != nil {
			t.Fatal(err)
		}
		if next == topology.Fenced {
			if _, err = m.Advance(topology.Cancelled); !errors.Is(err, topology.ErrMigrationState) {
				t.Fatal(err)
			}
		}
	}
	if _, err := m.Advance(topology.Copying); !errors.Is(err, topology.ErrMigrationState) {
		t.Fatal(err)
	}
}
