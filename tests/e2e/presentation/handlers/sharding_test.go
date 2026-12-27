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
	open := func(left, right *Runtime, init bool) *ModuleDataStore {
		catalog := repositories.PlacementCatalog{Pool: left.database}
		if init {
			owners := make([]string, 4096)
			for i := range owners {
				owners[i] = "left"
				if i < 3000 {
					owners[i] = "right"
				}
			}
			if err := catalog.Create(ctx, m, "records", topology.Map{Generation: 1, Policy: policy, Owners: owners}); err != nil {
				t.Fatal(err)
			}
		}
		mapping, err := catalog.Load(ctx, m, "records")
		if err != nil {
			t.Fatal(err)
		}
		repos := map[string]data.Repository{"left": left.moduleDataRepository, "right": right.moduleDataRepository}
		snap, err := routing.NewSnapshot(m, "records", uint64(mapping.Generation), mapping.Policy, mapping.Owners, repos)
		if err != nil {
			t.Fatal(err)
		}
		clear(mapping.Owners)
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
	s := open(left, right, true)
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
	s = open(left, right, false)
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
	if err = c.Move(ctx, m, ns, 1, 1, "b", "bad/id"); !errors.Is(err, topology.ErrInvalidMap) {
		t.Fatal(err)
	}
	results := make(chan error, 2)
	for _, target := range []string{"c", "d"} {
		go func() { results <- c.Move(ctx, m, ns, 1, 1, "b", target) }()
	}
	won := 0
	for range 2 {
		e := <-results
		if e == nil {
			won++
		} else if !errors.Is(e, topology.ErrStaleMap) {
			t.Fatal(e)
		}
	}
	got, err := c.Load(ctx, m, ns)
	if err != nil || won != 1 || got.Generation != 2 || got.Owners[0] != "a" || (got.Owners[1] != "c" && got.Owners[1] != "d") {
		t.Fatalf("wins %d map %v err %v", won, got, err)
	}
	if _, err = r.database.Exec(ctx, "UPDATE coordination.placements SET manifest='{}' WHERE engine_id=$1", m); err != nil {
		t.Fatal(err)
	}
	if _, err = c.Load(ctx, m, ns); !errors.Is(err, topology.ErrInvalidMap) {
		t.Fatal(err)
	}
}
