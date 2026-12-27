//go:build core_test_sources

package routing

import (
	"github.com/Zubrium/core/v3/domain/data"
	"github.com/Zubrium/core/v3/domain/topology"
	"testing"
)

func TestPlacementRejectsExcessivePartitionCount(t *testing.T) {
	for _, strategy := range []topology.Strategy{topology.Hash, topology.Affinity, topology.Striped} {
		p := topology.Placement{Strategy: strategy, Partitions: topology.MaxPartitions + 1}
		if strategy == topology.Striped {
			p.Stripes = 2
		}
		if p.Valid() {
			t.Fatalf("accepted oversized placement %v", p)
		}
	}
}

func TestPlacementVectors(t *testing.T) {
	for _, tc := range []struct {
		p    topology.Placement
		want [2]uint32
	}{
		{topology.Placement{Strategy: topology.Hash, Partitions: 4096}, [2]uint32{3591, 2201}},
		{topology.Placement{Strategy: topology.Affinity, Partitions: 4096}, [2]uint32{3786, 3786}},
		{topology.Placement{Strategy: topology.Striped, Partitions: 4096, Stripes: 8}, [2]uint32{3791, 3788}},
	} {
		for i, k := range []string{"a", "b"} {
			id, err := Partition(tc.p, data.Key{ScopeType: "global", ScopeID: "one", RecordKey: k})
			if err != nil || id != tc.want[i] {
				t.Fatalf("%v %s got %d %v", tc.p, k, id, err)
			}
		}
	}
	for _, p := range []topology.Placement{{}, {Strategy: "other", Partitions: 1}, {Strategy: "striped", Partitions: 2, Stripes: 3}, {Strategy: "single", Partitions: 2}} {
		if _, err := Partition(p, data.Key{}); err == nil {
			t.Fatalf("accepted %v", p)
		}
	}
}
