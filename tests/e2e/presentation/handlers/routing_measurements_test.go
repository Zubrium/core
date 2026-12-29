//go:build core_test_sources

package handlers

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/application/measurements"
	"github.com/Zubrium/core/v3/domain/access"
	"github.com/Zubrium/core/v3/domain/topology"
	"github.com/Zubrium/core/v3/presentation/config"
)

func TestSQLiteRuntimeRecordsRoutingAttempts(t *testing.T) {
	root := t.TempDir()
	if err := os.Chmod(root, 0700); err != nil {
		t.Fatal(err)
	}
	objects := filepath.Join(root, "objects")
	if err := os.Mkdir(objects, 0700); err != nil {
		t.Fatal(err)
	}
	recorder, err := measurements.NewAttemptRecorder(100*time.Millisecond, 20, 10)
	if err != nil {
		t.Fatal(err)
	}
	cfg := localStorageRuntimeConfig(filepath.Join(root, "system.db"), config.ObjectStoreConfig{Type: "fs", Directory: objects})
	groups := config.ShardingAccess{Monitoring: "shard_monitor", Shards: "shard_manage", Balancing: "shard_balance", Resources: "shard_resources", Coordinator: "shard_coordinator", Audit: "shard_audit"}
	for _, group := range []string{groups.Monitoring, groups.Shards, groups.Balancing, groups.Resources, groups.Coordinator, groups.Audit} {
		cfg.AccessGroups[group] = access.LevelWrite
	}
	p := topology.Placement{Strategy: topology.Single, Partitions: 1}
	cfg.Sharding = &config.ShardingConfig{SystemID: "system", Access: groups, OperationObserver: recorder, MaxJournalChangeBytes: 16 << 20,
		MigrationWorker: config.MigrationWorkerConfig{Concurrency: 1, PageRows: 1, PageBytes: 32 << 20, StepsPerTask: 1, LeaseDuration: 6 * time.Second, TaskTimeout: 3 * time.Second, PollInterval: 20 * time.Millisecond},
		Assignments:     []topology.Assignment{{ModuleID: "engine.test", Namespace: "records", Policy: p, InitialOwners: []string{"system"}, Initialize: true}}}
	r, _, err := startTestRuntime(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if err = recorder.Start(); err != nil {
		t.Fatal(err)
	}
	defer recorder.Stop()
	if err = r.Registry().Register("engine.test"); err != nil {
		t.Fatal(err)
	}
	store, err := r.registerDataModule(ModuleDataDescriptor{ModuleID: "engine.test", Namespaces: []ModuleDataNamespace{{Placement: Placement{Strategy: "single", Partitions: 1}, Mode: ModuleDataPersistent, Name: "records", ScopeTypes: []string{"global"}}}})
	if err != nil {
		t.Fatal(err)
	}
	// Start on a full bucket, then wait for the last operation's bucket to close.
	width := 100 * time.Millisecond
	from := time.Now().Truncate(width).Add(width)
	time.Sleep(time.Until(from))
	key := ModuleDataKey{Namespace: "records", ScopeType: "global", ScopeID: "global", RecordKey: "secret"}
	if _, err = store.Put(t.Context(), key, ModuleDataValue{Payload: []byte(`{"ok":true}`), PayloadVersion: 1}, ""); err != nil {
		t.Fatal(err)
	}
	if _, err = store.Get(t.Context(), key); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err = store.List(t.Context(), "records", "global", "global", "", nil, 10); err != nil {
		t.Fatal(err)
	}
	to := time.Now().Truncate(width).Add(width)
	time.Sleep(time.Until(to))
	var known, unknown uint64
	for at := from; at.Before(to); at = at.Add(width) {
		values, readErr := recorder.Read(at, at.Add(width))
		if readErr != nil {
			continue
		}
		for series, total := range values {
			if series.Module != "engine.test" || series.Namespace != "records" || series.Shard != "system" {
				t.Fatalf("unexpected series %+v", series)
			}
			if series.PartitionKnown {
				known += total.Count
			} else {
				unknown += total.Count
			}
		}
	}
	if known != 2 || unknown != 1 {
		t.Fatalf("known=%d unknown=%d", known, unknown)
	}
}
