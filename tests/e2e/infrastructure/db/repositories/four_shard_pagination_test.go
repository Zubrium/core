//go:build core_test_sources

package repositories

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	coordinator "github.com/Zubrium/core/v3/application/coordination"
	"github.com/Zubrium/core/v3/application/routing"
	"github.com/Zubrium/core/v3/domain/data"
	"github.com/Zubrium/core/v3/domain/topology"
	"github.com/Zubrium/core/v3/infrastructure/db"
	sqliteadapter "github.com/Zubrium/core/v3/infrastructure/db/adapters/sqlite"
)

// Four independent disposable databases exercise real fences, physical
// pagination, coordinator migration, and loss of one database connection.
func TestSQLiteFourShardPaginationAndOutage(t *testing.T) {
	root := t.TempDir()
	if err := os.Chmod(root, 0700); err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	names := []string{"one", "two", "three", "four"}
	pools := make(map[string]db.Pool)
	for _, name := range append([]string{"catalog"}, names...) {
		path := filepath.Join(root, name+".db")
		t.Logf("disposable SQLite %s", path)
		database, err := sqliteadapter.OpenSQLite(ctx, sqliteadapter.SQLiteConfig{Path: path, MaxConnections: 4, BusyTimeout: 2 * time.Second})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = database.Close() })
		pools[name] = database.RelationalPool()
	}
	testFourShardPaginationAndOutage(t, pools)
}

// The caller owns five pre-migrated disposable databases. Each dialect runs
// exactly the same scenario with its own pools.
func testFourShardPaginationAndOutage(t *testing.T, pools map[string]db.Pool, closeAfterMigration ...string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	names := []string{"one", "two", "three", "four"}
	stores := make(map[string]routing.PhysicalStore)
	for _, name := range names {
		if pools[name] == nil {
			t.Fatalf("missing pool %s", name)
		}
		stores[name] = PhysicalRepository{Pool: pools[name], Shard: name, MaxChangeBytes: 4096}
	}
	if pools["catalog"] == nil {
		t.Fatal("missing catalog")
	}
	const module, namespace = "engine.pagination", "records"
	policy := topology.Placement{Strategy: topology.Hash, Partitions: 4}
	assignments := []topology.Assignment{{ModuleID: module, Namespace: namespace, Policy: policy, InitialOwners: names, Initialize: true}}
	directory, err := routing.OpenDirectory(ctx, PlacementCatalog{Pool: pools["catalog"]}, assignments, stores)
	if err != nil {
		t.Fatal(err)
	}
	repo, err := directory.Lookup(module, namespace, policy)
	if err != nil {
		t.Fatal(err)
	}
	var expected []data.Key
	var healthy data.Key
	value := data.Value{Payload: []byte(`{"n":1}`), PayloadVersion: 1}
	for i := 0; i < 100; i++ {
		key := data.Key{Namespace: namespace, ScopeType: "global", ScopeID: "all", RecordKey: fmt.Sprintf("%03d", i)}
		part, e := topology.PartitionFor(policy, key)
		if e != nil {
			t.Fatal(e)
		}
		if part == 0 {
			healthy = key
		}
		if _, e = repo.Put(ctx, module, key, value, "", 1024, 1024); e != nil {
			t.Fatal(e)
		}
		expected = append(expected, key)
	}
	if healthy.RecordKey == "" {
		t.Fatal("no key on surviving shard")
	}
	keys, records, cursor, err := repo.List(ctx, module, namespace, "global", "all", "", nil, 7)
	if err != nil || len(records) != 7 || !slices.Equal(keys, expected[:7]) || cursor != expected[6].RecordKey {
		t.Fatalf("first page keys=%v cursor=%q error=%v", keys, cursor, err)
	}
	got := append([]data.Key(nil), keys...)
	migration := topology.Migration{ID: "page_move", Module: module, Namespace: namespace, Partition: 2, Generation: 1, Source: "three", Target: "two", Phase: topology.Copying}
	decisions := MigrationCatalog{Pool: pools["catalog"]}
	if err = decisions.Create(ctx, migration); err != nil {
		t.Fatal(err)
	}
	worker := coordinator.PartitionMigration{Decisions: decisions, Storage: MigrationStorage{Catalog: decisions, Shards: NewShardPools(pools), MaxChangeBytes: 4096, MaxPageBytes: 8192, PageRows: 8}}
	completed := false
	for step := 0; step < 200; step++ {
		done, e := worker.Step(ctx, migration.ID)
		if e != nil {
			t.Fatalf("migration step %d: %v", step, e)
		}
		if done {
			completed = true
			break
		}
	}
	if !completed {
		t.Fatal("migration did not finish")
	}
	current, err := (PlacementCatalog{Pool: pools["catalog"]}).Load(ctx, module, namespace)
	if err != nil || current.Generation != 2 || current.Owners[2] != "two" {
		t.Fatalf("placement %+v %v", current, err)
	}
	for cursor != "" {
		keys, records, next, e := repo.List(ctx, module, namespace, "global", "all", cursor, nil, 7)
		if e != nil || len(keys) != len(records) {
			t.Fatalf("page cursor=%q error=%v", cursor, e)
		}
		if next != "" && next <= cursor {
			t.Fatalf("cursor regressed %q -> %q", cursor, next)
		}
		got = append(got, keys...)
		if len(got) > len(expected) {
			t.Fatal("duplicate pages")
		}
		cursor = next
	}
	if !slices.Equal(got, expected) {
		t.Fatalf("lost or duplicated records: got %d expected %d", len(got), len(expected))
	}
	if err = pools["four"].Close(); err != nil {
		t.Fatal(err)
	}
	for _, name := range closeAfterMigration {
		if name == "four" || pools[name] == nil {
			t.Fatalf("invalid additional offline shard %q", name)
		}
		if err = pools[name].Close(); err != nil {
			t.Fatalf("close additional offline shard %s: %v", name, err)
		}
	}
	if _, err = repo.Get(ctx, module, healthy); err != nil {
		t.Fatalf("independent read: %v", err)
	}
	keys, records, cursor, err = repo.List(ctx, module, namespace, "global", "all", "", nil, 7)
	if err == nil || keys != nil || records != nil || cursor != "" {
		t.Fatalf("incomplete page leaked keys=%v cursor=%q error=%v", keys, cursor, err)
	}
	partial, ok := repo.(data.PartialRepository)
	if !ok {
		t.Fatal("partial reads unavailable")
	}
	page, err := partial.ListPartial(ctx, module, namespace, "global", "all", nil, 7)
	if err != nil || page.Complete || !page.Truncated || !slices.Equal(page.MissingPartitions, []uint32{3}) {
		t.Fatalf("partial=%+v error=%v", page, err)
	}
	var available []data.Key
	for _, key := range expected {
		part, _ := topology.PartitionFor(policy, key)
		if part != 3 {
			available = append(available, key)
		}
	}
	if !slices.Equal(page.Keys, available[:7]) {
		t.Fatalf("wrong partial keys=%v", page.Keys)
	}
}
