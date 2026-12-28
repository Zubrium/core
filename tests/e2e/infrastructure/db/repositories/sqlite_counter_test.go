//go:build core_test_sources

package repositories

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	app "github.com/Zubrium/core/v3/application/data"
	d "github.com/Zubrium/core/v3/domain/data"
	sqlite "github.com/Zubrium/core/v3/infrastructure/db/adapters/sqlite"
)

func TestSQLiteStrictCounterSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	cfg := sqlite.SQLiteConfig{Path: filepath.Join(dir, "counter.db"), MaxConnections: 4, BusyTimeout: 2 * time.Second}
	ctx := context.Background()
	limits := app.ModuleDataLimits{MaxEphemeralRecords: 1024, MaxEphemeralBytes: 64 << 20, MaxPayloadBytes: 1024, MaxIndexBytes: 1024, MaxBatchBytes: 2048, MaxPageBytes: 4096, MaxSelectors: 4, MaxSelectorValues: 8, MaxPageSize: 10, MaxBatchOperations: 10}
	desc := app.ModuleDataDescriptor{ModuleID: "engine.test", Namespaces: []app.ModuleDataNamespace{{Name: "counts", Mode: app.StoragePersistent, Placement: app.Placement{Strategy: "single", Partitions: 1}, ScopeTypes: []string{"global"}, Counter: &app.CounterConfig{Mode: app.CounterStrict, MaxAttempts: 100}}}}
	open := func() (*sqlite.SQLiteDatabase, *app.Store) {
		t.Helper()
		db, err := sqlite.OpenSQLite(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		repo := ModuleDataRepository{Pool: db.RelationalPool()}
		store, err := app.NewStore(repo, repo, desc, limits)
		if err != nil {
			t.Fatal(err)
		}
		return db, store
	}
	key := d.Key{Namespace: "counts", ScopeType: "global", ScopeID: "a", RecordKey: "views"}
	db, store := open()
	if _, err := store.AddCounter(ctx, key, 7); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, store = open()
	defer func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	}()
	value, err := store.AddCounter(ctx, key, -2)
	if err != nil || value.Value != 5 {
		t.Fatalf("value=%+v err=%v", value, err)
	}
}
