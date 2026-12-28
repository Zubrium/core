//go:build core_test_sources

package data

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/application/resource"
	d "github.com/Zubrium/core/v3/domain/data"
)

type blockedKeyRepository struct {
	d.Repository
	entered chan d.Key
	resume  chan struct{}
}

func (r *blockedKeyRepository) Get(ctx context.Context, module string, key d.Key) (d.Record, error) {
	select {
	case r.entered <- key:
	case <-ctx.Done():
		return d.Record{}, ctx.Err()
	}
	select {
	case <-r.resume:
		return d.Record{}, nil
	case <-ctx.Done():
		return d.Record{}, ctx.Err()
	}
}

func TestStoreKeyLimitIsScopedAndReleased(t *testing.T) {
	repo := &blockedKeyRepository{entered: make(chan d.Key, 2), resume: make(chan struct{})}
	limits := ModuleDataLimits{MaxEphemeralRecords: 1024, MaxEphemeralBytes: 64 << 20, MaxPayloadBytes: 1024, MaxIndexBytes: 1024, MaxBatchBytes: 2048, MaxPageBytes: 4096, MaxSelectors: 4, MaxSelectorValues: 8, MaxPageSize: 10, MaxBatchOperations: 10}
	ns := ModuleDataNamespace{Name: "records", Mode: StoragePersistent, Placement: Placement{Strategy: "single", Partitions: 1}, ScopeTypes: []string{"global"}, KeyLimit: &KeyLimitConfig{MaxPerKey: 1, MaxActiveKeys: 2, MaxQueued: 64, MaxQueuedPerKey: 64, MaxQueuedKeys: 640, WaitTimeout: 10 * time.Millisecond}}
	store, err := NewStore(repo, repo, ModuleDataDescriptor{ModuleID: "engine.test", Namespaces: []ModuleDataNamespace{ns}}, limits)
	if err != nil {
		t.Fatal(err)
	}
	key := d.Key{Namespace: "records", ScopeType: "global", ScopeID: "a", RecordKey: "1"}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	finished := make(chan error, 2)
	go func() { _, err := store.Get(ctx, key); finished <- err }()
	<-repo.entered
	if _, err = store.Get(ctx, key); !errors.Is(err, resource.ErrOverloaded) {
		t.Fatalf("hot key: %v", err)
	}
	other := key
	other.RecordKey = "2"
	go func() { _, err := store.Get(ctx, other); finished <- err }()
	<-repo.entered
	close(repo.resume)
	for i := 0; i < 2; i++ {
		if err = <-finished; err != nil {
			t.Fatal(err)
		}
	}
	if _, err = store.Get(ctx, key); err != nil {
		t.Fatalf("released: %v", err)
	}
	ns.KeyLimit = &KeyLimitConfig{}
	if _, err = NewStore(repo, repo, ModuleDataDescriptor{ModuleID: "engine.test", Namespaces: []ModuleDataNamespace{ns}}, limits); !errors.Is(err, ErrModuleDataInvalid) {
		t.Fatalf("invalid config: %v", err)
	}
}
