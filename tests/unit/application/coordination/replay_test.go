//go:build core_test_sources

package coordinator

import (
	"context"
	"errors"
	"testing"

	"github.com/Zubrium/core/v3/domain/topology"
)

type replayProbe struct {
	cursor  int64
	calls   int
	loseAck bool
}

func (p *replayProbe) Cursor(context.Context, string) (int64, error) { return p.cursor, nil }
func (p *replayProbe) Apply(_ context.Context, _ string, expected int64, changes []topology.Change) (bool, error) {
	p.calls++
	if p.cursor != expected {
		return false, nil
	}
	p.cursor = changes[len(changes)-1].Sequence
	if p.loseAck {
		p.loseAck = false
		return false, errors.New("ack lost")
	}
	return true, nil
}
func TestReplayAfterLostAcknowledgement(t *testing.T) {
	p := &replayProbe{loseAck: true}
	changes := []topology.Change{{Sequence: 1, Key: "a", Record: []byte("{}")}, {Sequence: 2, Key: "a", Deleted: true}}
	if _, err := Replay(t.Context(), p, "move", changes); err == nil {
		t.Fatal("expected lost acknowledgement")
	}
	n, err := Replay(t.Context(), p, "move", changes)
	if err != nil || n != 2 || p.calls != 1 {
		t.Fatalf("cursor %d calls %d error %v", n, p.calls, err)
	}
	if _, err = Replay(t.Context(), p, "move", []topology.Change{{Sequence: 4, Key: "b", Deleted: true}}); !errors.Is(err, topology.ErrJournal) || p.calls != 1 {
		t.Fatal(err)
	}
}

func TestReplayRejectsCorruptCommittedPrefix(t *testing.T) {
	p := &replayProbe{cursor: 2}
	for _, changes := range [][]topology.Change{
		{{Sequence: 1, Key: "a", Record: []byte("{")}},
		{{Sequence: 1, Key: "a", Deleted: true}, {Sequence: 1, Key: "a", Deleted: true}},
		{{Sequence: 2, Key: "a", Deleted: true}, {Sequence: 1, Key: "a", Deleted: true}},
	} {
		if _, err := Replay(t.Context(), p, "move", changes); !errors.Is(err, topology.ErrJournal) {
			t.Fatal(err)
		}
	}
	if p.calls != 0 {
		t.Fatal("corrupt batch reached store")
	}
}
