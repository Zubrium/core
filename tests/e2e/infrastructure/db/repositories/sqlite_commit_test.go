//go:build core_test_sources

package repositories

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	app "github.com/Zubrium/core/v3/application/data"
	d "github.com/Zubrium/core/v3/domain/data"
	sqlite "github.com/Zubrium/core/v3/infrastructure/db/adapters/sqlite"
)

func TestSQLiteIdempotentCommitRollbackAndExpiry(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	db, err := sqlite.OpenSQLite(ctx, sqlite.SQLiteConfig{Path: filepath.Join(dir, "commit.db"), MaxConnections: 4, BusyTimeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	}()
	repo := ModuleDataRepository{Pool: db.RelationalPool()}
	limits := app.ModuleDataLimits{MaxEphemeralRecords: 1024, MaxEphemeralBytes: 64 << 20, MaxPayloadBytes: 2048, MaxIndexBytes: 1024, MaxBatchBytes: 16384, MaxPageBytes: 4096, MaxSelectors: 4, MaxSelectorValues: 8, MaxPageSize: 10, MaxBatchOperations: 10}
	desc := app.ModuleDataDescriptor{ModuleID: "engine.test", Namespaces: []app.ModuleDataNamespace{{Name: "records", Mode: app.StoragePersistent, Placement: app.Placement{Strategy: "single", Partitions: 1}, ScopeTypes: []string{"global"}, Commit: &app.CommitConfig{Operations: map[string]time.Duration{"create": 200 * time.Millisecond}}}}}
	store, err := app.NewStore(repo, repo, desc, limits)
	if err != nil {
		t.Fatal(err)
	}
	key := d.Key{Namespace: "records", ScopeType: "global", ScopeID: "a", RecordKey: "one"}
	value := d.Value{Payload: []byte(`{"n":1}`), PayloadVersion: 1}
	req := app.CommitRequest{Token: app.CommitToken{OperationID: "create", Key: "unique", IssuedAt: time.Now()}, Mutations: []d.Mutation{{Key: key, Value: &value}}, Result: []byte(`{"id":"one"}`)}
	first, err := store.Commit(ctx, req)
	if err != nil || first.Replayed {
		t.Fatalf("first=%+v err=%v", first, err)
	}
	second, err := store.Commit(ctx, req)
	if err != nil || !second.Replayed || string(second.Result) != string(first.Result) {
		t.Fatalf("replay=%+v err=%v", second, err)
	}
	changed := req
	changed.Result = []byte(`{"id":"other"}`)
	if _, err = store.Commit(ctx, changed); !errors.Is(err, d.ErrConflict) {
		t.Fatalf("changed: %v", err)
	}
	badKey := key
	badKey.RecordKey = "two"
	bad := req
	bad.Token.Key = "other"
	bad.Mutations = []d.Mutation{{Key: badKey, Value: &value}, {Key: key, Value: &value}}
	if _, err = store.Commit(ctx, bad); !errors.Is(err, d.ErrConflict) {
		t.Fatalf("CAS: %v", err)
	}
	if _, err = store.Get(ctx, badKey); !errors.Is(err, d.ErrNotFound) {
		t.Fatalf("partial write: %v", err)
	}
	time.Sleep(time.Until(req.Token.IssuedAt.Add(210 * time.Millisecond)))
	if _, err = store.Commit(ctx, req); !errors.Is(err, d.ErrInvalid) {
		t.Fatalf("expired: %v", err)
	}
	if _, err = store.PruneCommitReceipts(ctx, "records", 0, "", 10); err != nil {
		t.Fatal(err)
	}
	if _, err = store.Commit(ctx, req); !errors.Is(err, d.ErrInvalid) {
		t.Fatalf("expired after cleanup: %v", err)
	}
}
