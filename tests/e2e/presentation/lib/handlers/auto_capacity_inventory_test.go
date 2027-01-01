//go:build core_test_sources

package handlers

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/application/balancing"
	"github.com/Zubrium/core/v3/domain/access"
	admissioncoord "github.com/Zubrium/core/v3/domain/coordination"
	"github.com/Zubrium/core/v3/domain/topology"
	"github.com/Zubrium/core/v3/presentation/lib/config"
)

type incompleteCapacityMeasurements struct {
	calls    atomic.Int32
	checked  chan struct{}
	complete bool
}

func (m *incompleteCapacityMeasurements) Snapshot(context.Context, string, string) (balancing.Snapshot, error) {
	if m.calls.Add(1) == 2 {
		close(m.checked)
	}
	at := time.Now()
	shard := balancing.Shard{ID: "system"}
	var usage balancing.Vector
	for i := range shard.Capacity {
		shard.Resources[i] = "system"
		shard.Capacity[i] = 100
		usage[i] = 90
	}
	shards := []balancing.Shard{shard}
	samples := []balancing.Sample{{At: at.Add(-time.Second), Shard: "system", Usage: usage, Present: balancing.AllMetrics}, {At: at, Shard: "system", Usage: usage, Present: balancing.AllMetrics}}
	if m.complete {
		second := balancing.Shard{ID: "second"}
		for i := range second.Capacity {
			second.Resources[i] = "second"
			second.Capacity[i] = 100
		}
		shards = append(shards, second)
		samples = append(samples, balancing.Sample{At: at.Add(-time.Second), Shard: "second", Usage: usage, Present: balancing.AllMetrics}, balancing.Sample{At: at, Shard: "second", Usage: usage, Present: balancing.AllMetrics})
	}
	return balancing.Snapshot{Shards: shards, Samples: samples, Partitions: []balancing.Partition{
		{Namespace: "records", ID: 0, Owner: "system", Generation: 1, Present: balancing.AllMetrics},
		{Namespace: "records", ID: 1, Owner: "system", Generation: 1, Present: balancing.AllMetrics},
	}}, nil
}

func TestAutomaticSQLiteCapacityRejectsIncompleteShardInventory(t *testing.T) {
	testAutomaticSQLiteCapacityInventory(t, false)
}
func TestAutomaticSQLiteCapacityAcceptsCompleteShardInventory(t *testing.T) {
	testAutomaticSQLiteCapacityInventory(t, true)
}

func testAutomaticSQLiteCapacityInventory(t *testing.T, complete bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	root := t.TempDir()
	if err := os.Chmod(root, 0700); err != nil {
		t.Fatal(err)
	}
	objects := filepath.Join(root, "objects")
	auto := filepath.Join(root, "auto")
	for _, dir := range []string{objects, auto} {
		if err := os.Mkdir(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	cfg := localStorageRuntimeConfig(filepath.Join(root, "system.db"), config.ObjectStoreConfig{Type: "fs", Directory: objects})
	second := cfg.Database
	second.SQLitePath = filepath.Join(root, "second.db")
	groups := config.ShardingAccess{Monitoring: "shard_monitor", Shards: "shard_manage", Balancing: "shard_balance", Resources: "shard_resources", Coordinator: "shard_coordinator", Audit: "shard_audit"}
	for _, g := range []string{groups.Monitoring, groups.Shards, groups.Balancing, groups.Resources, groups.Coordinator, groups.Audit} {
		cfg.AccessGroups[g] = access.LevelWrite
	}
	policy := topology.Placement{Strategy: topology.Hash, Partitions: 2}
	measurements := &incompleteCapacityMeasurements{checked: make(chan struct{}), complete: complete}
	cfg.Sharding = &config.ShardingConfig{Access: groups, SystemID: "system", MaxJournalChangeBytes: 16 << 20,
		MigrationWorker: config.MigrationWorkerConfig{Concurrency: 1, PageRows: 1, PageBytes: 32 << 20, StepsPerTask: 1, LeaseDuration: 6 * time.Second, TaskTimeout: 3 * time.Second, PollInterval: 20 * time.Millisecond},
		Shards:          []config.ShardConfig{{ID: "second", Database: second}}, Dynamic: &config.DynamicShardsConfig{AutoSQLite: &config.AutoSQLiteConfig{Directory: auto, MaxShards: 1, MinFreeBytes: 1}, SyncInterval: time.Hour},
		AutoBalance: &config.AutoBalanceConfig{Interval: 50 * time.Millisecond, Measurements: measurements, Scopes: []balancing.Scope{{Module: "engine.shard", Namespace: "records", Policy: balancing.Config{Window: 2, MinWindowDuration: 500 * time.Millisecond, MaxSampleGap: 2 * time.Second, MaxSampleAge: time.Minute, HighWatermark: .8, MinImprovement: .1}}}},
		Assignments: []topology.Assignment{{ModuleID: "engine.shard", Namespace: "records", Policy: policy, InitialOwners: []string{"system", "system"}, Initialize: true}}}
	r, _, err := startTestRuntime(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if err = r.Registry().Register("coordinator"); err != nil {
		t.Fatal(err)
	}
	err = r.startCoordinator(ctx, config.CoordinatorRuntimeConfig{CoreAdmission: admissioncoord.AdmissionPolicy{Freshness: admissioncoord.FreshnessPolicy{Mode: admissioncoord.KeepUntilComplete}, Mode: admissioncoord.AllowQueued, MaxPending: 10000}, Fingerprint: strings.Repeat("d", 64), InstanceLease: 9 * time.Second, HeartbeatInterval: time.Second, RetryBase: 20 * time.Millisecond, RetryMaximum: time.Second, MaxAttempts: 5, MaxWorkflowTasks: 2, MaxChildrenPerTask: 1, WorkflowRetention: time.Hour, ShutdownTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if err = r.activateCoordinator(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-measurements.checked:
	case <-ctx.Done():
		t.Fatal("capacity observation was not reached")
	}
	path := filepath.Join(auto, "autosqlite-0001.db")
	maxWait := 750 * time.Millisecond
	if complete {
		maxWait = 10 * time.Second
	}
	deadline := time.NewTimer(maxWait)
	defer deadline.Stop()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			if complete {
				ids, err := r.shardManager.ShardIDs(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if slices.Contains(ids, "autosqlite-0001") {
					if _, err := os.Stat(path); err != nil {
						t.Fatal(err)
					}
					return
				}
			} else if _, err := os.Stat(path); err == nil {
				t.Fatal("provisioned from incomplete inventory")
			} else if !os.IsNotExist(err) {
				t.Fatal(err)
			}
		case <-deadline.C:
			if complete {
				t.Fatal("complete inventory did not provision a shard")
			}
			return
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
}
