//go:build core_test_sources

package handlers

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/domain/access"
	"github.com/Zubrium/core/v3/domain/topology"
	storageLock "github.com/Zubrium/core/v3/infrastructure/storage/lock"
	"github.com/Zubrium/core/v3/presentation/lib/config"
)

// A failure after opening a previous shard must release every acquired lock.
func TestShardStartupFailureReleasesResources(t *testing.T) {
	root := t.TempDir()
	if err := os.Chmod(root, 0700); err != nil {
		t.Fatal(err)
	}
	objects := filepath.Join(root, "objects")
	if err := os.Mkdir(objects, 0700); err != nil {
		t.Fatal(err)
	}
	cfg := localStorageRuntimeConfig(filepath.Join(root, "system.db"), config.ObjectStoreConfig{Type: "fs", Directory: objects})
	first, bad := cfg.Database, cfg.Database
	first.SQLitePath = filepath.Join(root, "first.db")
	// An existing directory cannot be opened as a SQLite database.
	bad.SQLitePath = filepath.Join(root, "not-a-database")
	if err := os.Mkdir(bad.SQLitePath, 0700); err != nil {
		t.Fatal(err)
	}
	groups := config.ShardingAccess{Monitoring: "shard_monitor", Shards: "shard_manage", Balancing: "shard_balance", Resources: "shard_resources", Coordinator: "shard_coordinator", Audit: "shard_audit"}
	for _, group := range []string{groups.Monitoring, groups.Shards, groups.Balancing, groups.Resources, groups.Coordinator, groups.Audit} {
		cfg.AccessGroups[group] = access.LevelWrite
	}
	policy := topology.Placement{Strategy: topology.Hash, Partitions: 2}
	cfg.Sharding = &config.ShardingConfig{Access: groups, SystemID: "system", MaxJournalChangeBytes: 16 << 20,
		MigrationWorker: config.MigrationWorkerConfig{Concurrency: 1, PageRows: 10, PageBytes: 32 << 20, StepsPerTask: 1, LeaseDuration: 6 * time.Second, TaskTimeout: 3 * time.Second, PollInterval: time.Second},
		Shards:          []config.ShardConfig{{ID: "first", Database: first}, {ID: "bad", Database: bad}},
		Assignments:     []topology.Assignment{{ModuleID: "engine.test", Namespace: "records", Policy: policy, InitialOwners: []string{"system", "first"}, Initialize: true}}}
	r, _, err := startTestRuntime(t.Context(), cfg)
	if err == nil {
		_ = r.Close()
		t.Fatal("invalid second shard started")
	}
	if !strings.Contains(err.Error(), "open shard bad") {
		t.Fatalf("unexpected startup failure: %v", err)
	}
	if _, err := os.Stat(first.SQLitePath); err != nil {
		t.Fatalf("first shard was not opened: %v", err)
	}
	for _, path := range []string{filepath.Join(objects, ".website-engine.lock"), cfg.Database.SQLitePath + ".website-engine.lock", first.SQLitePath + ".website-engine.lock"} {
		l, err := storageLock.Acquire(path)
		if err != nil {
			t.Fatalf("lock retained after failed startup: %s: %v", path, err)
		}
		if err = l.Close(); err != nil {
			t.Fatal(err)
		}
	}
	cfg.Sharding.Shards[1].Database.SQLitePath = filepath.Join(root, "second.db")
	r, _, err = startTestRuntime(t.Context(), cfg)
	if err != nil {
		t.Fatalf("restart after correcting shard: %v", err)
	}
	if err = r.Close(); err != nil {
		t.Fatal(err)
	}
}
