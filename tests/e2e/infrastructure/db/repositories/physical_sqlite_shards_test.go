//go:build core_test_sources

package repositories

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/application/routing"
	"github.com/Zubrium/core/v3/domain/data"
	"github.com/Zubrium/core/v3/domain/topology"
	"github.com/Zubrium/core/v3/infrastructure/db"
	sqliteadapter "github.com/Zubrium/core/v3/infrastructure/db/adapters/sqlite"
	"github.com/Zubrium/core/v3/infrastructure/storage/fs"
)

// TestPhysicalSQLiteShards uses only newly created directories on two
// explicitly selected filesystems. Closing pools simulates loss of access
// to the second device without interrupting the device or other processes.
func TestPhysicalSQLiteShards(t *testing.T) {
	id := os.Getenv("CORE_QA_SQLITE_RUN_ID")
	if id == "" {
		t.Skip("physical SQLite QA requires explicit run ID and roots")
	}
	if !regexp.MustCompile(`^[a-f0-9]{32}$`).MatchString(id) {
		t.Fatal("invalid run ID")
	}
	roots := []string{os.Getenv("CORE_QA_SQLITE_ROOT_A"), os.Getenv("CORE_QA_SQLITE_ROOT_B")}
	dirs := make([]string, len(roots))
	for i, root := range roots {
		if !filepath.IsAbs(root) || filepath.Clean(root) != root {
			t.Fatal("absolute clean filesystem roots required")
		}
		dirs[i] = filepath.Join(root, "core-sqlite-qa-"+id+[]string{"-a", "-b"}[i])
	}
	names := [][]string{{"catalog", "one", "two"}, {"three", "four"}}
	devices := make([]uint64, 0, 2)
	for i, dir := range dirs {
		// Exclusive creation prevents opening or removing an existing directory.
		if err := os.Mkdir(dir, 0700); err != nil {
			t.Fatal(err)
		}
		dir, files := dir, names[i]
		t.Cleanup(func() {
			for _, name := range files {
				for _, suffix := range []string{"", "-wal", "-shm", "-journal", ".website-engine.lock"} {
					path := filepath.Join(dir, name+".db"+suffix)
					if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
						t.Errorf("remove owned SQLite file %s: %v", path, err)
					}
				}
			}
			if err := os.Remove(dir); err != nil {
				t.Errorf("remove owned directory %s: %v", dir, err)
			}
		})
		device, err := fs.FilesystemDevice(dir)
		if err != nil {
			t.Fatal(err)
		}
		devices = append(devices, device)
	}
	if devices[0] == devices[1] {
		t.Fatal("both roots resolve to the same filesystem")
	}
	t.Logf("filesystem device IDs: %d and %d", devices[0], devices[1])
	pools := make(map[string]db.Pool)
	paths := make(map[string]string)
	for i, dir := range dirs {
		for _, name := range names[i] {
			path := filepath.Join(dir, name+".db")
			paths[name] = path
			t.Logf("disposable SQLite %s", path)
			database, err := sqliteadapter.OpenSQLite(t.Context(), sqliteadapter.SQLiteConfig{
				Path: path, MaxConnections: 4, BusyTimeout: 2 * time.Second,
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = database.Close() })
			pools[name] = database.RelationalPool()
		}
	}
	testFourShardPaginationAndOutage(t, pools, "three")

	// Reopen every database from the existing files, as after a restart.
	for name, pool := range pools {
		if err := pool.Close(); err != nil {
			t.Fatalf("close %s: %v", name, err)
		}
	}
	reopened := make(map[string]db.Pool)
	stores := make(map[string]routing.PhysicalStore)
	for name, path := range paths {
		database, err := sqliteadapter.OpenExistingSQLite(t.Context(), sqliteadapter.SQLiteConfig{
			Path: path, MaxConnections: 4, BusyTimeout: 2 * time.Second,
		})
		if err != nil {
			t.Fatalf("reopen %s: %v", name, err)
		}
		t.Cleanup(func() {
			if err := database.Close(); err != nil {
				t.Errorf("close reopened SQLite: %v", err)
			}
		})
		reopened[name] = database.RelationalPool()
		if name != "catalog" {
			stores[name] = PhysicalRepository{Pool: reopened[name], Shard: name, MaxChangeBytes: 4096}
		}
	}
	const module, namespace = "engine.pagination", "records"
	policy := topology.Placement{Strategy: topology.Hash, Partitions: 4}
	catalog := PlacementCatalog{Pool: reopened["catalog"]}
	placement, err := catalog.Load(t.Context(), module, namespace)
	if err != nil || placement.Generation != 2 || len(placement.Owners) != 4 || placement.Owners[2] != "two" {
		t.Fatalf("reopened placement: %+v %v", placement, err)
	}
	directory, err := routing.OpenDirectory(t.Context(), catalog, []topology.Assignment{
		{ModuleID: module, Namespace: namespace, Policy: policy},
	}, stores)
	if err != nil {
		t.Fatalf("reopen directory: %v", err)
	}
	repo, err := directory.Lookup(module, namespace, policy)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 100; i++ {
		key := data.Key{Namespace: namespace, ScopeType: "global", ScopeID: "all", RecordKey: fmt.Sprintf("%03d", i)}
		record, err := repo.Get(t.Context(), module, key)
		if err != nil || string(record.Payload) != `{"n":1}` {
			t.Fatalf("reopened record %s: %s %v", key.RecordKey, record.Payload, err)
		}
	}
}
