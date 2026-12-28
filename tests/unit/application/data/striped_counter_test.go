//go:build core_test_sources

package data

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	d "github.com/Zubrium/core/v3/domain/data"
)

type movingStripeRepo struct {
	counterRepository
	reads       int
	movingReads int
}

func (r *movingStripeRepo) Get(ctx context.Context, module string, key d.Key) (d.Record, error) {
	r.mu.Lock()
	r.reads++
	if r.reads <= r.movingReads {
		r.revision++
		rev, _ := d.PersistentRevision(r.revision)
		raw, _ := json.Marshal(stripeValue{Value: int64(r.reads)})
		r.records[key] = d.Record{Payload: raw, PayloadVersion: 1, Revision: rev}
	}
	r.mu.Unlock()
	return r.counterRepository.Get(ctx, module, key)
}

func TestStripedCounterSnapshotFencesAndReleases(t *testing.T) {
	repo := &movingStripeRepo{counterRepository: counterRepository{records: map[d.Key]d.Record{}}, movingReads: 4}
	limits := ModuleDataLimits{MaxEphemeralRecords: 1024, MaxEphemeralBytes: 64 << 20, MaxPayloadBytes: 1024, MaxIndexBytes: 1024, MaxBatchBytes: 2048, MaxPageBytes: 4096, MaxSelectors: 4, MaxSelectorValues: 8, MaxPageSize: 10, MaxBatchOperations: 10}
	ns := ModuleDataNamespace{Name: "counts", Mode: StoragePersistent, Placement: Placement{Strategy: "single", Partitions: 1}, ScopeTypes: []string{"global"}, KeyLimit: &KeyLimitConfig{MaxPerKey: 10, MaxActiveKeys: 10, MaxQueued: 64, MaxQueuedPerKey: 64, MaxQueuedKeys: 640, WaitTimeout: time.Second}, Counter: &CounterConfig{Mode: CounterStriped, MaxAttempts: 100, Striped: &StripedCounterConfig{Stripes: 2, SnapshotAttempts: 1, PauseDuration: time.Second}}}
	store, err := NewStore(repo, repo, ModuleDataDescriptor{ModuleID: "engine.test", Namespaces: []ModuleDataNamespace{ns}}, limits)
	if err != nil {
		t.Fatal(err)
	}
	key := d.Key{Namespace: "counts", ScopeType: "global", ScopeID: "a", RecordKey: "views"}
	value, err := store.SnapshotCounter(context.Background(), key)
	if err != nil || value != 7 {
		t.Fatalf("snapshot=%d err=%v", value, err)
	}
	for _, row := range repo.records {
		var stripe stripeValue
		if json.Unmarshal(row.Payload, &stripe) != nil || stripe.PauseID != "" {
			t.Fatalf("not released: %+v", stripe)
		}
	}
	if err = store.IncrementStripedCounter(context.Background(), key, 5); err != nil {
		t.Fatal(err)
	}
	value, err = store.EstimateCounter(context.Background(), key)
	if err != nil || value != 12 {
		t.Fatalf("estimate=%d err=%v", value, err)
	}
}

type movedCounter struct {
	*movingStripeRepo
	generation uint64
}

func (m *movedCounter) PlacementGeneration(context.Context) (uint64, error) {
	m.generation++
	return m.generation, nil
}

func TestCounterRejectsGenerationChange(t *testing.T) {
	for _, moves := range []int{0, 4} {
		repo := &movingStripeRepo{counterRepository: counterRepository{records: map[d.Key]d.Record{}}, movingReads: moves}
		limits := ModuleDataLimits{MaxEphemeralRecords: 1024, MaxEphemeralBytes: 64 << 20, MaxPayloadBytes: 1024, MaxIndexBytes: 1024, MaxBatchBytes: 2048, MaxPageBytes: 4096, MaxSelectors: 4, MaxSelectorValues: 8, MaxPageSize: 10, MaxBatchOperations: 10}
		ns := ModuleDataNamespace{Name: "counts", Mode: StoragePersistent, Placement: Placement{Strategy: "single", Partitions: 1}, ScopeTypes: []string{"global"}, KeyLimit: &KeyLimitConfig{MaxPerKey: 10, MaxActiveKeys: 10, MaxQueued: 64, MaxQueuedPerKey: 64, MaxQueuedKeys: 640, WaitTimeout: time.Second}, Counter: &CounterConfig{Mode: CounterStriped, MaxAttempts: 100, Striped: &StripedCounterConfig{Stripes: 2, SnapshotAttempts: 1, PauseDuration: time.Second}}}
		store, err := NewStore(repo, repo, ModuleDataDescriptor{ModuleID: "engine.test", Namespaces: []ModuleDataNamespace{ns}}, limits)
		if err != nil {
			t.Fatal(err)
		}
		key := d.Key{Namespace: "counts", ScopeType: "global", ScopeID: "a", RecordKey: "views"}

		binding := store.namespaces["counts"]
		binding.routed = &movedCounter{movingStripeRepo: repo}
		store.namespaces["counts"] = binding
		if value, e := store.SnapshotCounter(t.Context(), key); e != ErrModuleDataConflict || value != 0 {
			t.Fatalf("moves=%d snapshot=%d err=%v", moves, value, e)
		}
		for _, row := range repo.records {
			var stripe stripeValue
			if json.Unmarshal(row.Payload, &stripe) != nil || stripe.PauseID != "" {
				t.Fatal("stripe left paused after generation change")
			}
		}
	}
}
