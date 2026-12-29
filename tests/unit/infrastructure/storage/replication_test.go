//go:build core_test_sources

package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"reflect"
	"sync"
	"testing"

	domain "github.com/Zubrium/core/v3/domain/storage"
)

type memoryReplica struct {
	domain.Store
	mu          sync.Mutex
	data        []byte
	unavailable bool
	lostAck     bool
	corrupt     bool
}

func (s *memoryReplica) Put(ctx context.Context, key string, r io.Reader, size int64, ct string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.unavailable {
		return domain.ErrUnavailable
	}
	if s.data != nil {
		return domain.ErrConflict
	}
	b, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	if int64(len(b)) != size {
		return domain.ErrSize
	}
	s.data = b
	if s.lostAck {
		return domain.ErrUnavailable
	}
	return nil
}
func (s *memoryReplica) Read(ctx context.Context, key string) (io.ReadCloser, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.unavailable {
		return nil, domain.ErrUnavailable
	}
	if s.data == nil {
		return nil, domain.ErrNotFound
	}
	b := append([]byte(nil), s.data...)
	if s.corrupt && len(b) > 0 {
		b[0] ^= 1
	}
	return io.NopCloser(bytes.NewReader(b)), nil
}

func TestReplicaWriterRequiresVerifiedIndependentCopies(t *testing.T) {
	a, b, c := &memoryReplica{}, &memoryReplica{lostAck: true}, &memoryReplica{unavailable: true}
	targets := []ReplicaTarget{{"a", "node-a", a}, {"b", "node-b", b}, {"c", "node-c", c}}
	w, err := NewReplicaWriter(targets, ReplicaPolicy{Copies: 3, Minimum: 2})
	if err != nil {
		t.Fatal(err)
	}
	key := "00000000-0000-0000-0000-000000000001"
	data := bytes.Repeat([]byte("test"), 40000)
	ids, err := w.Write(context.Background(), key, bytes.NewReader(data), int64(len(data)), "application/octet-stream")
	if err != nil || len(ids) != 2 || ids[0] != "a" || ids[1] != "b" {
		t.Fatalf("ids=%v err=%v", ids, err)
	}
	c.unavailable = false
	a.corrupt = true
	ids, err = w.Write(context.Background(), key, bytes.NewReader(data), int64(len(data)), "application/octet-stream")
	if err != nil || len(ids) != 2 || ids[0] != "b" || ids[1] != "c" {
		t.Fatalf("reconcile ids=%v err=%v", ids, err)
	}
	b.unavailable = true
	c.unavailable = true
	ids, err = w.Write(context.Background(), key, bytes.NewReader(data), int64(len(data)), "application/octet-stream")
	if !errors.Is(err, domain.ErrUnavailable) || len(ids) != 0 {
		t.Fatalf("threshold ids=%v err=%v", ids, err)
	}
	targets[1].FailureDomain = "node-a"
	if _, err = NewReplicaWriter(targets, ReplicaPolicy{Copies: 3, Minimum: 2}); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("shared domain accepted: %v", err)
	}
}

func TestReplicaWriterRejectsTruncatedAndCancelledInput(t *testing.T) {
	w, err := NewReplicaWriter([]ReplicaTarget{{"a", "a", &memoryReplica{}}}, ReplicaPolicy{1, 1})
	if err != nil {
		t.Fatal(err)
	}
	key := "00000000-0000-0000-0000-000000000001"
	if _, err = w.Write(context.Background(), key, bytes.NewReader([]byte("x")), 2, "text/plain"); err == nil {
		t.Fatal("short input accepted")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err = w.Write(ctx, key, bytes.NewReader(nil), 0, "text/plain"); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel: %v", err)
	}
}

type expiringWriteGuard struct {
	calls       int
	validChecks int
}

func (g *expiringWriteGuard) Check(context.Context) error {
	g.calls++
	if g.calls > g.validChecks {
		return errPlacementLost
	}
	return nil
}

var errPlacementLost = errors.New("placement lost")

func TestReplicaAcknowledgementRequiresCurrentProof(t *testing.T) {
	key := "00000000-0000-0000-0000-000000000001"
	data := []byte("verified")
	h, _ := domain.NewBlockHasher(8, 1)
	_, _ = h.Write(data)
	m, _ := h.Finish()
	for _, n := range []int{0, 1} {
		store := &memoryReplica{}
		if n == 0 {
			store.data = data
		}
		guard := &expiringWriteGuard{validChecks: n}
		w, err := NewReplicaWriter([]ReplicaTarget{{"a", "one", GuardedStore{Store: store, Guard: guard}}}, ReplicaPolicy{1, 1})
		if err != nil {
			t.Fatal(err)
		}
		ids, err := w.Write(t.Context(), key, bytes.NewReader(data), int64(len(data)), "text/plain")
		if !errors.Is(err, errPlacementLost) || len(ids) != 0 {
			t.Errorf("checks=%d invalid write acknowledgement: %v %v", n, ids, err)
		}
		ids, err = w.Repair(t.Context(), key, m, []string{"a"}, []string{"a"}, "text/plain")
		if !errors.Is(err, errPlacementLost) || len(ids) != 0 {
			t.Errorf("checks=%d invalid repair acknowledgement: %v %v", n, ids, err)
		}
	}
}

func TestShardedReplicaPlacementIsStableAndDistributed(t *testing.T) {
	targets := []ReplicaTarget{
		{"a", "node-a", &memoryReplica{}}, {"b", "node-b", &memoryReplica{}},
		{"c", "node-c", &memoryReplica{}}, {"d", "node-d", &memoryReplica{}},
	}
	w, err := NewShardedReplicaWriter(targets, ReplicaPolicy{Copies: 2, Minimum: 2})
	if err != nil {
		t.Fatal(err)
	}
	counts := map[string]int{}
	for i := 0; i < 1000; i++ {
		key := fmt.Sprintf("%08d", i)
		plan := w.TargetIDsFor(key)
		if len(plan) != 2 || plan[0] == plan[1] || !reflect.DeepEqual(plan, w.TargetIDsFor(key)) {
			t.Fatalf("unstable plan: %v", plan)
		}
		for _, id := range plan {
			counts[id]++
		}
	}
	for _, target := range targets {
		if counts[target.ID] < 400 || counts[target.ID] > 600 {
			t.Fatalf("unbalanced distribution: %v", counts)
		}
	}
	key := "00000000-0000-0000-0000-000000000001"
	data := []byte("immutable")
	confirmed, err := w.Write(context.Background(), key, bytes.NewReader(data), int64(len(data)), "text/plain")
	if err != nil || !reflect.DeepEqual(confirmed, w.TargetIDsFor(key)) {
		t.Fatalf("write: %v %v", confirmed, err)
	}
}
