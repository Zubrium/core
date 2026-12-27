//go:build core_test_sources

package routing

import (
	"errors"
	"github.com/Zubrium/core/v3/domain/topology"
	"testing"
)

func TestJournalRejectsGapsAndInvalidTombstones(t *testing.T) {
	good := []topology.Change{{Sequence: 3, Key: "a", Record: []byte("{}")}, {Sequence: 4, Key: "b", Deleted: true}}
	if n, err := topology.ValidateChanges(2, good); err != nil || n != 4 {
		t.Fatalf("%d %v", n, err)
	}
	for _, bad := range []topology.Change{{Sequence: 5, Key: "a", Deleted: true}, {Sequence: 4, Key: "a", Deleted: true, Record: []byte("{}")}, {Sequence: 4, Key: "a", Record: []byte("{")}} {
		if n, err := topology.ValidateChanges(2, []topology.Change{good[0], bad}); n != 2 || !errors.Is(err, topology.ErrJournal) {
			t.Fatalf("%d %v", n, err)
		}
	}
}
