//go:build core_test_sources

package handlers

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	hostconfig "github.com/Zubrium/core/v3/presentation/lib/config"
)

func TestRecordChangeWatchSQLite(t *testing.T) {
	root := t.TempDir()
	if err := os.Chmod(root, 0700); err != nil {
		t.Fatal(err)
	}
	objects := filepath.Join(root, "objects")
	if err := os.Mkdir(objects, 0700); err != nil {
		t.Fatal(err)
	}
	cfg := localStorageRuntimeConfig(filepath.Join(root, "core.db"), hostconfig.ObjectStoreConfig{Type: "fs", Directory: objects})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	rt, _, err := startTestRuntime(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	d := ModuleDataDescriptor{ModuleID: "engine.watch-test", Namespaces: []ModuleDataNamespace{{
		Name: "records", Mode: ModuleDataPersistent, Placement: Placement{Strategy: "single", Partitions: 1}, ScopeTypes: []string{"global"},
		ChangeWatch: &ModuleDataChangeWatch{MaxSubscribers: 1, PollInterval: 30 * time.Millisecond},
	}}}
	if err = rt.Registry().Register(d.ModuleID); err != nil {
		t.Fatal(err)
	}
	store, err := rt.registerDataModule(d)
	if err != nil {
		t.Fatal(err)
	}
	key := ModuleDataKey{Namespace: "records", ScopeType: "global", ScopeID: "all", RecordKey: "one"}
	child, stop := context.WithCancel(ctx)
	defer stop()
	ch, err := store.SubscribeChanges(child, key)
	if err != nil {
		t.Fatal(err)
	}
	receive := func() ModuleDataRecordChange {
		t.Helper()
		select {
		case c, ok := <-ch:
			if !ok || c.Err != nil {
				t.Fatalf("watch closed or failed: %v", c.Err)
			}
			return c
		case <-ctx.Done():
			t.Fatal(ctx.Err())
			return ModuleDataRecordChange{}
		}
	}
	if c := receive(); c.Record != nil {
		t.Fatal("expected absent record")
	}
	if _, err = store.SubscribeChanges(ctx, key); !errors.Is(err, ErrModuleDataOverloaded) {
		t.Fatalf("expected limit: %v", err)
	}
	value := ModuleDataValue{Payload: []byte(`{"n":1}`), PayloadVersion: 1}
	row, err := store.Put(ctx, key, value, "")
	if err != nil {
		t.Fatal(err)
	}
	c := receive()
	if c.Record == nil || c.Record.Revision != row.Revision {
		t.Fatal("missing creation")
	}
	c.Record.Payload[0] = '!'
	stored, err := store.Get(ctx, key)
	if err != nil || stored.Payload[0] != '{' {
		t.Fatal("watch leaked storage buffer", err)
	}
	if err = store.Delete(ctx, key, row.Revision); err != nil {
		t.Fatal(err)
	}
	if c = receive(); c.Record != nil {
		t.Fatal("expected deletion")
	}
	stop()
	for range ch {
	}
	waitCtx, waitCancel := context.WithTimeout(ctx, 60*time.Millisecond)
	defer waitCancel()
	if _, err = store.WaitForChange(waitCtx, key, ""); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("wait cancellation: %v", err)
	}
	if _, err = store.Put(ctx, key, value, ""); err != nil {
		t.Fatal(err)
	}
	if r, err := store.WaitForChange(ctx, key, ""); err != nil || r == nil {
		t.Fatalf("wait current: %v", err)
	}
}
