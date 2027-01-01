//go:build core_test_sources

package handlers

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/application/balancing"
	"github.com/Zubrium/core/v3/domain/access"
	"github.com/Zubrium/core/v3/domain/topology"
	sqliteadapter "github.com/Zubrium/core/v3/infrastructure/db/adapters/sqlite"
	"github.com/Zubrium/core/v3/infrastructure/db/repositories"
	"github.com/Zubrium/core/v3/presentation/lib/config"
)

type testShardResolver map[string]config.ShardConfig

func (r testShardResolver) ResolveShard(_ context.Context, id string) (config.ShardConfig, error) {
	s, ok := r[id]
	if !ok {
		return config.ShardConfig{}, topology.ErrPlacementProof
	}
	return s, nil
}

func TestDynamicSQLiteShardLifecycle(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	if err := os.Chmod(root, 0700); err != nil {
		t.Fatal(err)
	}
	objects := filepath.Join(root, "objects")
	if err := os.Mkdir(objects, 0700); err != nil {
		t.Fatal(err)
	}
	cfg := localStorageRuntimeConfig(filepath.Join(root, "system.db"), config.ObjectStoreConfig{Type: "fs", Directory: objects})
	shard := config.ShardConfig{ID: "extra", Database: cfg.Database}
	shard.Database.SQLitePath = filepath.Join(root, "extra.db")
	prepared, err := sqliteadapter.OpenSQLite(ctx, sqliteadapter.SQLiteConfig{Path: shard.Database.SQLitePath, MaxConnections: 8, BusyTimeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if err = prepared.Close(); err != nil {
		t.Fatal(err)
	}
	groups := config.ShardingAccess{Monitoring: "shard_monitor", Shards: "shard_manage", Balancing: "shard_balance", Resources: "shard_resources", Coordinator: "shard_coordinator", Audit: "shard_audit"}
	for _, g := range []string{groups.Monitoring, groups.Shards, groups.Balancing, groups.Resources, groups.Coordinator, groups.Audit} {
		cfg.AccessGroups[g] = access.LevelWrite
	}
	policy := topology.Placement{Strategy: topology.Hash, Partitions: 2}
	cfg.Sharding = &config.ShardingConfig{Access: groups, SystemID: "system", MaxJournalChangeBytes: 16 << 20,
		MigrationWorker: config.MigrationWorkerConfig{Concurrency: 1, PageRows: 1, PageBytes: 32 << 20, StepsPerTask: 1, LeaseDuration: 6 * time.Second, TaskTimeout: 3 * time.Second, PollInterval: 20 * time.Millisecond},
		Dynamic:         &config.DynamicShardsConfig{Resolver: testShardResolver{"extra": shard}, SyncInterval: time.Hour},
		Assignments:     []topology.Assignment{{ModuleID: "engine.shard", Namespace: "records", Policy: policy, InitialOwners: []string{"system", "system"}, Initialize: true}}}
	r, secret, err := startTestRuntime(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	session, err := r.authenticate(ctx, secret)
	if err != nil {
		t.Fatal(err)
	}
	cap := r.Sharding()
	checkInventory := func(want ...string) {
		t.Helper()
		ids, err := r.shardManager.ShardIDs(ctx)
		if err != nil || !slices.Equal(ids, want) {
			t.Fatalf("inventory %v want %v: %v", ids, want, err)
		}
	}
	checkInventory("system")
	if err = cap.RegisterShard(ctx, Session{}, "extra"); err == nil {
		t.Fatal("unauthorized registration")
	}
	if err = cap.RegisterShard(ctx, session, "unknown"); err == nil {
		t.Fatal("unknown resource registered")
	}
	if err = cap.RegisterShard(ctx, session, "extra"); err != nil {
		t.Fatal(err)
	}
	checkInventory("extra", "system")
	if err = cap.RegisterShard(ctx, session, "extra"); err == nil {
		t.Fatal("duplicate registration")
	}
	if err = cap.DetachShard(ctx, session, "extra"); err == nil {
		t.Fatal("active shard detached")
	}
	if err = cap.DrainShard(ctx, session, "extra"); err != nil {
		t.Fatal(err)
	}
	checkInventory("extra", "system")
	m := topology.Migration{ID: strings.Repeat("a", 64), Module: "engine.shard", Namespace: "records", Partition: 0, Generation: 1, Source: "system", Target: "extra", Phase: topology.Copying}
	if err = r.migrationStorage.Catalog.Create(ctx, m); !errors.Is(err, topology.ErrMigrationState) {
		t.Fatalf("draining target: %v", err)
	}
	if err = r.Close(); err != nil {
		t.Fatal(err)
	}
	r, _, err = startTestRuntime(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	checkInventory("extra", "system")
	records, err := r.shardManager.List(ctx)
	if err != nil || len(records) != 1 || records[0].State != repositories.ShardDraining {
		t.Fatalf("records %v %v", records, err)
	}
	if err = r.shardManager.Detach(ctx, "extra", "test-actor"); err != nil {
		t.Fatal(err)
	}
	checkInventory("system")
	if r.migrationStorage.Shards.Get("extra") != nil {
		t.Fatal("detached pool remains")
	}
	var audits int
	if err = r.database.QueryRow(ctx, `SELECT count(*) FROM coordination.shard_audit`).Scan(&audits); err != nil || audits != 3 {
		t.Fatalf("audit %d %v", audits, err)
	}
	if _, err = os.Stat(shard.Database.SQLitePath); err != nil {
		t.Fatal("detached database removed", err)
	}
}

type emptyBalanceMeasurements struct{}

func (emptyBalanceMeasurements) Snapshot(context.Context, string, string) (balancing.Snapshot, error) {
	return balancing.Snapshot{}, nil
}
func TestAutomaticSQLiteShardProvisionBounds(t *testing.T) {
	ctx := t.Context()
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
	unknown := filepath.Join(auto, "autosqlite-0001.db")
	if err := os.WriteFile(unknown, []byte("unknown"), 0600); err != nil {
		t.Fatal(err)
	}
	cfg := localStorageRuntimeConfig(filepath.Join(root, "system.db"), config.ObjectStoreConfig{Type: "fs", Directory: objects})
	groups := config.ShardingAccess{Monitoring: "shard_monitor", Shards: "shard_manage", Balancing: "shard_balance", Resources: "shard_resources", Coordinator: "shard_coordinator", Audit: "shard_audit"}
	for _, g := range []string{groups.Monitoring, groups.Shards, groups.Balancing, groups.Resources, groups.Coordinator, groups.Audit} {
		cfg.AccessGroups[g] = access.LevelWrite
	}
	policy := topology.Placement{Strategy: topology.Hash, Partitions: 2}
	cfg.Sharding = &config.ShardingConfig{Access: groups, SystemID: "system", MaxJournalChangeBytes: 16 << 20,
		MigrationWorker: config.MigrationWorkerConfig{Concurrency: 1, PageRows: 1, PageBytes: 32 << 20, StepsPerTask: 1, LeaseDuration: 6 * time.Second, TaskTimeout: 3 * time.Second, PollInterval: 20 * time.Millisecond},
		Dynamic:         &config.DynamicShardsConfig{AutoSQLite: &config.AutoSQLiteConfig{Directory: auto, MaxShards: 2, MinFreeBytes: 1}, SyncInterval: time.Hour},
		AutoBalance:     &config.AutoBalanceConfig{Interval: time.Hour, Measurements: emptyBalanceMeasurements{}, Scopes: []balancing.Scope{{Module: "engine.shard", Namespace: "records", Policy: balancing.Config{Window: 2, MinWindowDuration: 500 * time.Millisecond, MaxSampleGap: 2 * time.Second, MaxSampleAge: time.Minute, HighWatermark: .8, MinImprovement: .1}}}},
		Assignments:     []topology.Assignment{{ModuleID: "engine.shard", Namespace: "records", Policy: policy, InitialOwners: []string{"system", "system"}, Initialize: true}}}
	r, _, err := startTestRuntime(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	observed, err := r.shardManager.ShardIDs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	id, err := r.shardManager.ProvisionSQLite(ctx, observed)
	if err != nil || id != "autosqlite-0002" {
		t.Fatalf("provision %s %v", id, err)
	}
	observed, err = r.shardManager.ShardIDs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = r.shardManager.ProvisionSQLite(ctx, observed); err == nil {
		t.Fatal("limit not enforced")
	}
	raw, err := os.ReadFile(unknown)
	if err != nil || string(raw) != "unknown" {
		t.Fatal("unknown file modified", err)
	}
	if err = r.shardManager.Register(ctx, "autosqlite-0001", "operator"); err == nil {
		t.Fatal("reserved slot accepted")
	}
	if err = r.Close(); err != nil {
		t.Fatal(err)
	}
	r, _, err = startTestRuntime(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if r.migrationStorage.Shards.Get(id) == nil {
		t.Fatal("provisioned shard missing after restart")
	}
}
