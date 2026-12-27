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
