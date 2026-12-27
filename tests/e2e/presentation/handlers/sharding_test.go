//go:build core_test_sources

package handlers

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	app "github.com/Zubrium/core/v3/application/data"
	"github.com/Zubrium/core/v3/application/routing"
	"github.com/Zubrium/core/v3/domain/data"
	"github.com/Zubrium/core/v3/domain/topology"
	"github.com/Zubrium/core/v3/infrastructure/db/repositories"
	"github.com/Zubrium/core/v3/presentation/config"
)

func TestTwoPhysicalSQLiteShards(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	start := func(name string) *Runtime {
		dir := filepath.Join(root, name)
		objects := filepath.Join(dir, "objects")
		if err := os.MkdirAll(objects, 0700); err != nil {
			t.Fatal(err)
		}
		cfg := localStorageRuntimeConfig(filepath.Join(dir, "core.db"), config.ObjectStoreConfig{Type: "fs", Directory: objects})
		cfg.ModuleData.MaxPageBytes = 8 << 20
		r, _, err := startTestRuntime(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = r.Close() })
		return r
	}
	const m = "engine.shard"
	policy := Placement{Strategy: "hash", Partitions: 4096}
	desc := ModuleDataDescriptor{ModuleID: m, Namespaces: []ModuleDataNamespace{{Name: "records", Mode: ModuleDataPersistent, Placement: policy, ScopeTypes: []string{"global"}}}}
	open := func(left, right *Runtime) *ModuleDataStore {
		owners := make([]string, 4096)
		for i := range owners {
			owners[i] = "left"
			if i < 3000 {
				owners[i] = "right"
			}
		}
		repos := map[string]data.Repository{"left": left.moduleDataRepository, "right": right.moduleDataRepository}
		snap, err := routing.NewSnapshot(m, "records", 1, policy, owners, repos)
		if err != nil {
			t.Fatal(err)
		}
		clear(owners)
		clear(repos)
		s, err := app.NewStore(snap, left.moduleDataMemory, desc, left.moduleDataLimits)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	key := func(k string) data.Key {
		return data.Key{Namespace: "records", ScopeType: "global", ScopeID: "one", RecordKey: k}
	}
	left, right := start("left"), start("right")
	s := open(left, right)
	for _, k := range []string{"d", "b", "a", "c"} {
		if _, err := s.Put(ctx, key(k), data.Value{Payload: []byte("{}"), PayloadVersion: 1}, ""); err != nil {
			t.Fatal(err)
		}
	}
	for _, pair := range []struct {
		r               *Runtime
		present, absent string
	}{{left, "a", "b"}, {right, "b", "a"}} {
		if _, err := pair.r.moduleDataRepository.Get(ctx, m, key(pair.present)); err != nil {
			t.Fatal(err)
		}
		if _, err := pair.r.moduleDataRepository.Get(ctx, m, key(pair.absent)); !errors.Is(err, data.ErrNotFound) {
			t.Fatalf("unexpected copy %v", err)
		}
		if err := pair.r.Close(); err != nil {
			t.Fatal(err)
		}
	}
	left, right = start("left"), start("right")
	s = open(left, right)
	after := ""
	for _, want := range []string{"ab", "cd"} {
		keys, rows, next, err := s.List(ctx, "records", "global", "one", after, nil, 2)
		if err != nil || len(rows) != 2 || len(keys) != 2 || keys[0].RecordKey+keys[1].RecordKey != want {
			t.Fatalf("page %v %v", keys, err)
		}
		if want == "ab" && next != "b" || want == "cd" && next != "" {
			t.Fatalf("cursor %q", next)
		}
		after = next
	}
	if err := right.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Get(ctx, key("a")); err != nil {
		t.Fatal(err)
	}
	keys, rows, next, err := s.List(ctx, "records", "global", "one", "", nil, 2)
	if err == nil || keys != nil || rows != nil || next != "" {
		t.Fatalf("partial page %v %q %v", keys, next, err)
	}
}

func TestPlacementCatalogSQLite(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	objects := filepath.Join(root, "objects")
	if err := os.Mkdir(objects, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(root, 0700); err != nil {
		t.Fatal(err)
	}
	cfg := localStorageRuntimeConfig(filepath.Join(root, "core.db"), config.ObjectStoreConfig{Type: "fs", Directory: objects})
	r, _, err := startTestRuntime(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	c := repositories.PlacementCatalog{Pool: r.database}
	const m = "engine.shard"
	const ns = "records"
	if _, err = c.Load(ctx, m, ns); !errors.Is(err, topology.ErrMissingMap) {
		t.Fatal(err)
	}
	initial := topology.Map{Generation: 1, Policy: Placement{Strategy: "hash", Partitions: 2}, Owners: []string{"a", "b"}}
	if err = c.Create(ctx, m, ns, initial); err != nil {
		t.Fatal(err)
	}
	if err = c.Create(ctx, m, ns, initial); !errors.Is(err, topology.ErrStaleMap) {
		t.Fatal(err)
	}
	stale := repositories.ModuleDataRepository{Pool: repositories.GuardedPool{Pool: r.database, Module: m, Namespace: ns, Generation: 2}}
	key := data.Key{Namespace: ns, ScopeType: "global", ScopeID: "all", RecordKey: "guarded"}
	value := data.Value{Payload: []byte("{}"), PayloadVersion: 1}
	if _, err := stale.Put(ctx, m, key, value, "", 4096, 1024); !errors.Is(err, topology.ErrStaleMap) {
		t.Fatalf("stale write: %v", err)
	}
	guarded := repositories.ModuleDataRepository{Pool: repositories.GuardedPool{Pool: r.database, Module: m, Namespace: ns, Generation: 1}}
	if _, err := guarded.Put(ctx, m, key, value, "", 4096, 1024); err != nil {
		t.Fatal(err)
	}
	gotRecord, err := guarded.Get(ctx, m, key)
	if err != nil {
		t.Fatal(err)
	}
	if err := stale.Delete(ctx, m, key, gotRecord.Revision); !errors.Is(err, topology.ErrStaleMap) {
		t.Fatalf("stale delete: %v", err)
	}
	tx, err := r.database.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err = repositories.LockPlacement(ctx, tx, m, ns, 2); !errors.Is(err, topology.ErrStaleMap) {
		_ = tx.Rollback(ctx)
		t.Fatal(err)
	}
	if err = repositories.LockPlacement(ctx, tx, m, ns, 1); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatal(err)
	}
	if err = tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if err = c.Move(ctx, m, ns, 1, 1, "b", "c"); !errors.Is(err, topology.ErrMoveUnavailable) {
		t.Fatal(err)
	}
	got, err := c.Load(ctx, m, ns)
	if err != nil || got.Generation != 1 || got.Owners[1] != "b" {
		t.Fatalf("unexpected move: %v %v", got, err)
	}

	if _, err = r.database.Exec(ctx, "UPDATE coordination.placements SET manifest='{}' WHERE engine_id=$1", m); err != nil {
		t.Fatal(err)
	}
	if _, err = c.Load(ctx, m, ns); !errors.Is(err, topology.ErrInvalidMap) {
		t.Fatal(err)
	}
}

func TestRuntimeShardDirectory(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	for _, dir := range []string{"system", "second", "objects"} {
		if err := os.Mkdir(filepath.Join(root, dir), 0700); err != nil {
			t.Fatal(err)
		}
	}
	cfg := localStorageRuntimeConfig(filepath.Join(root, "system", "core.db"), config.ObjectStoreConfig{Type: "fs", Directory: filepath.Join(root, "objects")})
	second := cfg.Database
	second.SQLitePath = filepath.Join(root, "second", "core.db")
	const m = "engine.shard"
	policy := Placement{Strategy: "hash", Partitions: 2}
	cfg.Sharding = &config.ShardingConfig{SystemID: "system", Shards: []config.ShardConfig{{ID: "second", Database: second}}, Assignments: []topology.Assignment{{ModuleID: m, Namespace: "records", Policy: policy, InitialOwners: []string{"system", "second"}, Initialize: true}}}
	desc := ModuleDataDescriptor{ModuleID: m, Namespaces: []ModuleDataNamespace{{Name: "records", Mode: ModuleDataPersistent, Placement: policy, ScopeTypes: []string{"global"}}}}
	start := func() (*Runtime, *ModuleDataStore) {
		r, _, err := startTestRuntime(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = r.Close() })
		if err = r.Registry().Register(m); err != nil {
			t.Fatal(err)
		}
		wrong := desc
		wrong.Namespaces = append([]ModuleDataNamespace(nil), desc.Namespaces...)
		wrong.Namespaces[0].Placement.Strategy = "affinity"
		if _, err = r.Data().RegisterDataModule(wrong); !errors.Is(err, routing.ErrPlacement) {
			t.Fatalf("mismatched policy: %v", err)
		}
		s, err := r.Data().RegisterDataModule(desc)
		if err != nil {
			t.Fatal(err)
		}
		return r, s
	}
	bad := second
	bad.SQLitePath = filepath.Join(root, "second")
	cfg.Sharding.Shards[0].Database = bad
	if r, _, err := startTestRuntime(ctx, cfg); err == nil {
		_ = r.Close()
		t.Fatal("opened directory as database")
	}
	cfg.Sharding.Shards[0].Database = second
	r, s := start()
	key := func(k string) data.Key {
		return data.Key{Namespace: "records", ScopeType: "global", ScopeID: "one", RecordKey: k}
	}
	for _, k := range []string{"a", "d"} {
		if _, err := s.Put(ctx, key(k), data.Value{Payload: []byte("{}"), PayloadVersion: 1}, ""); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := r.moduleDataRepository.Get(ctx, m, key("a")); !errors.Is(err, data.ErrNotFound) {
		t.Fatalf("unexpected system copy: %v", err)
	}
	if _, err := r.moduleDataRepository.Get(ctx, m, key("d")); err != nil {
		t.Fatal(err)
	}
	closed := make(chan error, 4)
	for range 4 {
		go func(rt *Runtime) { closed <- rt.Close() }(r)
	}
	for range 4 {
		if err := <-closed; err != nil {
			t.Fatal(err)
		}
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	if r.valid() == nil {
		t.Fatal("closed runtime is valid")
	}
	cfg.Sharding.Assignments[0].InitialOwners = []string{"second", "system"}
	r, s = start()
	for _, k := range []string{"a", "d"} {
		if _, err := s.Get(ctx, key(k)); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	standalone := cfg
	standalone.Sharding = nil
	if rt, _, err := startTestRuntime(ctx, standalone); !errors.Is(err, routing.ErrPlacement) {
		if rt != nil {
			_ = rt.Close()
		}
		t.Fatalf("catalog bypass %v", err)
	}
	missing := filepath.Join(root, "second", "missing.db")
	cfg.Sharding.Shards[0].Database.SQLitePath = missing
	if rt, _, err := startTestRuntime(ctx, cfg); err == nil {
		_ = rt.Close()
		t.Fatal("missing database silently recreated")
	}
	if _, err := os.Stat(missing); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unexpected replacement %v", err)
	}
	cfg.Sharding.Shards[0].Database = second
	cfg.Sharding.Assignments[0].InitialOwners = nil
	cfg.Sharding.Assignments[0].Initialize = false
	cfg.Sharding.Shards = nil
	if r, _, err := startTestRuntime(ctx, cfg); !errors.Is(err, routing.ErrPlacement) {
		if r != nil {
			_ = r.Close()
		}
		t.Fatalf("missing shard: %v", err)
	}
	cfg.Sharding.Shards = []config.ShardConfig{{ID: "second", Database: second}}
	_, s = start()
	if _, err := s.Get(ctx, key("a")); err != nil {
		t.Fatal(err)
	}
}
