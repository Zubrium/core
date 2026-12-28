//go:build core_test_sources

package repositories

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	app "github.com/Zubrium/core/v3/application/data"
	d "github.com/Zubrium/core/v3/domain/data"
	sqlite "github.com/Zubrium/core/v3/infrastructure/db/adapters/sqlite"
)

type heldSQLiteCounter struct {
	ModuleDataRepository
	hot              d.Key
	once             sync.Once
	entered, proceed chan struct{}
}

func (r *heldSQLiteCounter) Get(ctx context.Context, module string, key d.Key) (d.Record, error) {
	if key == r.hot {
		var waitErr error
		r.once.Do(func() {
			close(r.entered)
			select {
			case <-r.proceed:
			case <-ctx.Done():
				waitErr = ctx.Err()
			}
		})
		if waitErr != nil {
			return d.Record{}, waitErr
		}
	}
	return r.ModuleDataRepository.Get(ctx, module, key)
}

func TestSQLiteHotKeyQueuePreservesIndependentCounter(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	db, err := sqlite.OpenSQLite(ctx, sqlite.SQLiteConfig{Path: filepath.Join(dir, "queue.db"), MaxConnections: 4, BusyTimeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	}()
	hot := d.Key{Namespace: "counts", ScopeType: "global", ScopeID: "a", RecordKey: "hot"}
	other := hot
	other.RecordKey = "other"
	repo := &heldSQLiteCounter{ModuleDataRepository: ModuleDataRepository{Pool: db.RelationalPool()}, hot: hot, entered: make(chan struct{}), proceed: make(chan struct{})}
	limits := app.ModuleDataLimits{MaxEphemeralRecords: 1024, MaxEphemeralBytes: 64 << 20, MaxPayloadBytes: 1024, MaxIndexBytes: 1024, MaxBatchBytes: 2048, MaxPageBytes: 4096, MaxSelectors: 4, MaxSelectorValues: 8, MaxPageSize: 10, MaxBatchOperations: 10}
	desc := app.ModuleDataDescriptor{ModuleID: "engine.test", Namespaces: []app.ModuleDataNamespace{{Name: "counts", Mode: app.StoragePersistent, Placement: app.Placement{Strategy: "single", Partitions: 1}, ScopeTypes: []string{"global"}, KeyLimit: &app.KeyLimitConfig{MaxPerKey: 1, MaxActiveKeys: 2, MaxQueued: 4, MaxQueuedPerKey: 4, MaxQueuedKeys: 4, WaitTimeout: 5 * time.Second}, Counter: &app.CounterConfig{Mode: app.CounterStrict, MaxAttempts: 100}}}}
	store, err := app.NewStore(repo, repo, desc, limits)
	if err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 2)
	go func() { _, err := store.AddCounter(ctx, hot, 1); result <- err }()
	select {
	case <-repo.entered:
	case err := <-result:
		t.Fatalf("hot operation failed before entering: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	started := make(chan struct{})
	go func() { close(started); _, err := store.AddCounter(ctx, hot, 1); result <- err }()
	<-started
	independent, err := store.AddCounter(ctx, other, 1)
	if err != nil || independent.Value != 1 {
		close(repo.proceed)
		t.Fatalf("independent counter: %+v %v", independent, err)
	}
	select {
	case err := <-result:
		close(repo.proceed)
		t.Fatalf("hot operation completed before release: %v", err)
	case <-time.After(30 * time.Millisecond):
	}
	close(repo.proceed)
	for i := 0; i < 2; i++ {
		select {
		case err := <-result:
			if err != nil {
				t.Fatal(err)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	value, err := store.GetCounter(ctx, hot)
	if err != nil || value.Value != 2 {
		t.Fatalf("hot counter: %+v %v", value, err)
	}
}
