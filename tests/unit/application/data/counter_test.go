//go:build core_test_sources

package data

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"sync"
	"testing"

	d "github.com/Zubrium/core/v3/domain/data"
)

type counterRepository struct {
	d.Repository
	mu       sync.Mutex
	records  map[d.Key]d.Record
	revision int64
	puts     int
	unknown  bool
}

func (r *counterRepository) Get(_ context.Context, _ string, key d.Key) (d.Record, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	v, ok := r.records[key]
	if !ok {
		return d.Record{}, d.ErrNotFound
	}
	v.Payload = append(json.RawMessage(nil), v.Payload...)
	return v, nil
}
func (r *counterRepository) Put(_ context.Context, _ string, key d.Key, v d.Value, expected d.Revision, _, _ int) (d.Record, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.puts++
	old := r.records[key]
	if old.Revision != expected {
		return d.Record{}, d.ErrConflict
	}
	r.revision++
	rev, _ := d.PersistentRevision(r.revision)
	row := d.Record{Payload: append(json.RawMessage(nil), v.Payload...), PayloadVersion: v.PayloadVersion, Revision: rev}
	r.records[key] = row
	if r.unknown {
		return d.Record{}, d.ErrOutcomeUnknown
	}
	return row, nil
}
func TestStrictCounterCASAndUnknownOutcome(t *testing.T) {
	repo := &counterRepository{records: map[d.Key]d.Record{}}
	limits := ModuleDataLimits{MaxEphemeralRecords: 1024, MaxEphemeralBytes: 64 << 20, MaxPayloadBytes: 1024, MaxIndexBytes: 1024, MaxBatchBytes: 2048, MaxPageBytes: 4096, MaxSelectors: 4, MaxSelectorValues: 8, MaxPageSize: 10, MaxBatchOperations: 10}
	ns := ModuleDataNamespace{Name: "counts", Mode: StoragePersistent, Placement: Placement{Strategy: "single", Partitions: 1}, ScopeTypes: []string{"global"}, Counter: &CounterConfig{Mode: CounterStrict, MaxAttempts: 100}}
	store, err := NewStore(repo, repo, ModuleDataDescriptor{ModuleID: "engine.test", Namespaces: []ModuleDataNamespace{ns}}, limits)
	if err != nil {
		t.Fatal(err)
	}
	key := d.Key{Namespace: "counts", ScopeType: "global", ScopeID: "a", RecordKey: "views"}
	ctx := context.Background()
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := store.AddCounter(ctx, key, 1)
			if err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	v, err := store.GetCounter(ctx, key)
	if err != nil || v.Value != 20 {
		t.Fatalf("value=%+v err=%v", v, err)
	}
	if _, err = store.Put(ctx, key, d.Value{Payload: []byte(`{"value":0}`), PayloadVersion: 1}, v.Revision); !errors.Is(err, d.ErrInvalid) {
		t.Fatalf("raw write: %v", err)
	}
	if _, err = store.AddCounter(ctx, key, math.MaxInt64); !errors.Is(err, d.ErrLimit) {
		t.Fatalf("overflow: %v", err)
	}
	repo.mu.Lock()
	repo.unknown = true
	before := repo.puts
	repo.mu.Unlock()
	if _, err = store.AddCounter(ctx, key, 1); !errors.Is(err, d.ErrOutcomeUnknown) {
		t.Fatalf("unknown: %v", err)
	}
	repo.mu.Lock()
	after := repo.puts
	repo.mu.Unlock()
	if after != before+1 {
		t.Fatalf("uncertain write retried: %d", after-before)
	}
	v, err = store.GetCounter(ctx, key)
	if err != nil || v.Value != 21 {
		t.Fatalf("committed value=%+v err=%v", v, err)
	}
}
