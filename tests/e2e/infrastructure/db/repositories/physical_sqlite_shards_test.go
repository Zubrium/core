//go:build core_test_sources

package repositories

import (
	"os"
	"path/filepath"
	"regexp"
	"testing"
	"time"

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
	for i, dir := range dirs {
		for _, name := range names[i] {
			path := filepath.Join(dir, name+".db")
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
}
