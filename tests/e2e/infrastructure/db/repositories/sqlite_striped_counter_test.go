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

func TestSQLiteStripedCounterConcurrentSnapshot(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	db, err := sqlite.OpenSQLite(ctx, sqlite.SQLiteConfig{Path: filepath.Join(dir, "stripes.db"), MaxConnections: 4, BusyTimeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	}()
	repo := ModuleDataRepository{Pool: db.RelationalPool()}
	limits := app.ModuleDataLimits{MaxEphemeralRecords: 1024, MaxEphemeralBytes: 64 << 20, MaxPayloadBytes: 1024, MaxIndexBytes: 1024, MaxBatchBytes: 2048, MaxPageBytes: 4096, MaxSelectors: 4, MaxSelectorValues: 8, MaxPageSize: 10, MaxBatchOperations: 10}
	desc := app.ModuleDataDescriptor{ModuleID: "engine.test", Namespaces: []app.ModuleDataNamespace{{Name: "counts", Mode: app.StoragePersistent, Placement: app.Placement{Strategy: "single", Partitions: 1}, ScopeTypes: []string{"global"}, KeyLimit: &app.KeyLimitConfig{MaxPerKey: 50, MaxActiveKeys: 10, MaxQueued: 64, MaxQueuedPerKey: 64, MaxQueuedKeys: 640, WaitTimeout: time.Second}, Counter: &app.CounterConfig{Mode: app.CounterStriped, MaxAttempts: 100, Striped: &app.StripedCounterConfig{Stripes: 4, SnapshotAttempts: 2, PauseDuration: time.Second}}}}}
	store, err := app.NewStore(repo, repo, desc, limits)
	if err != nil {
		t.Fatal(err)
	}
	key := d.Key{Namespace: "counts", ScopeType: "global", ScopeID: "a", RecordKey: "views"}
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := store.IncrementStripedCounter(ctx, key, 1); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	for _, read := range []func(context.Context, d.Key) (int64, error){store.EstimateCounter, store.SnapshotCounter} {
		n, err := read(ctx, key)
		if err != nil || n != 20 {
			t.Fatalf("value=%d err=%v", n, err)
		}
	}
}
