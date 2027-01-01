//go:build core_test_sources

package handlers

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/application/balancing"
	"github.com/Zubrium/core/v3/domain/access"
	admissioncoord "github.com/Zubrium/core/v3/domain/coordination"
	"github.com/Zubrium/core/v3/domain/data"
	"github.com/Zubrium/core/v3/domain/topology"
	"github.com/Zubrium/core/v3/presentation/lib/config"
)

// The gate becomes active only after a real copied page has been committed.
// Both the planner and worker then wait until the test changes measurements.
type replanMeasurements struct {
	mu          sync.RWMutex
	runtime     *Runtime
	migration   string
	overloaded  atomic.Bool
	unavailable atomic.Bool
	staleOther  atomic.Bool
	gated       atomic.Bool
	copied      chan struct{}
	resume      chan struct{}
	once        sync.Once
	release     sync.Once
}

func (m *replanMeasurements) Snapshot(ctx context.Context, module, namespace string) (balancing.Snapshot, error) {
	m.mu.RLock()
	runtime := m.runtime
	m.mu.RUnlock()
	if m.gated.Load() && runtime != nil {
		var id, cursor string
		err := runtime.database.QueryRow(ctx, `SELECT migration_id FROM coordination.partition_migrations WHERE phase='copying' LIMIT 1`).Scan(&id)
		target := runtime.migrationStorage.Shards.Get("second")
		if err == nil && target != nil && target.QueryRow(ctx, `SELECT copy_cursor FROM coordination.partition_streams WHERE migration_id=$1`, id).Scan(&cursor) == nil && cursor != "" {
			m.once.Do(func() { m.mu.Lock(); m.migration = id; m.mu.Unlock(); close(m.copied) })
			select {
			case <-m.resume:
			case <-ctx.Done():
				return balancing.Snapshot{}, ctx.Err()
			}
		}
	}
	if m.unavailable.Load() {
		return balancing.Snapshot{}, errors.New("test measurements unavailable")
	}
	at := time.Now()
	source, target := balancing.Shard{ID: "system"}, balancing.Shard{ID: "second"}
	var a, b, d balancing.Vector
	for i := range source.Capacity {
		source.Resources[i], target.Resources[i] = "system", "second"
		source.Capacity[i], target.Capacity[i] = 100, 100
		a[i], b[i] = 30, 10
		if m.overloaded.Load() {
			a[i], d[i] = 90, 30
		}
	}
	otherOwner := "second"
	if m.staleOther.Load() {
		otherOwner = "system"
	}
	parts := []balancing.Partition{
		{Namespace: namespace, ID: 0, Owner: "system", Generation: 1, Demand: d, Present: balancing.AllMetrics},
		{Namespace: namespace, ID: 1, Owner: otherOwner, Generation: 1, Present: balancing.AllMetrics},
	}
	return balancing.Snapshot{Shards: []balancing.Shard{source, target}, Samples: []balancing.Sample{
		{At: at.Add(-200 * time.Millisecond), Shard: "system", Usage: a, Present: balancing.AllMetrics}, {At: at, Shard: "system", Usage: a, Present: balancing.AllMetrics},
		{At: at.Add(-200 * time.Millisecond), Shard: "second", Usage: b, Present: balancing.AllMetrics}, {At: at, Shard: "second", Usage: b, Present: balancing.AllMetrics},
	}, Partitions: parts}, nil
}

func (m *replanMeasurements) unblock() { m.release.Do(func() { close(m.resume) }) }

func TestSQLiteAutomaticBalanceCancelsAndReplansDuringCopy(t *testing.T) {
	for _, reason := range []string{"pressure_relief", "measurements_unavailable", "stale_other_partition"} {
		t.Run(reason, func(t *testing.T) { testSQLiteAutomaticBalanceReplan(t, reason) })
	}
}

func testSQLiteAutomaticBalanceReplan(t *testing.T, reason string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	root := t.TempDir()
	for _, dir := range []string{"system", "second", "objects"} {
		if err := os.Mkdir(filepath.Join(root, dir), 0700); err != nil {
			t.Fatal(err)
		}
	}
	t.Logf("disposable SQLite %s %s FS %s", filepath.Join(root, "system", "core.db"), filepath.Join(root, "second", "core.db"), filepath.Join(root, "objects"))
	cfg := localStorageRuntimeConfig(filepath.Join(root, "system", "core.db"), config.ObjectStoreConfig{Type: "fs", Directory: filepath.Join(root, "objects")})
	second := cfg.Database
	second.SQLitePath = filepath.Join(root, "second", "core.db")
	groups := config.ShardingAccess{Monitoring: "shard_monitor", Shards: "shard_manage", Balancing: "shard_balance", Resources: "shard_resources", Coordinator: "shard_coordinator", Audit: "shard_audit"}
	for _, g := range []string{groups.Monitoring, groups.Shards, groups.Balancing, groups.Resources, groups.Coordinator, groups.Audit} {
		cfg.AccessGroups[g] = access.LevelWrite
	}
	const module = "engine.autoreplan"
	policy := topology.Placement{Strategy: topology.Hash, Partitions: 2}
	measurements := &replanMeasurements{copied: make(chan struct{}), resume: make(chan struct{})}
	measurements.overloaded.Store(true)
	measurements.gated.Store(true)
	cfg.Sharding = &config.ShardingConfig{Access: groups, MaxJournalChangeBytes: 16 << 20, SystemID: "system",
		MigrationWorker: config.MigrationWorkerConfig{Concurrency: 1, PageRows: 1, PageBytes: 32 << 20, StepsPerTask: 1, LeaseDuration: 6 * time.Second, TaskTimeout: 3 * time.Second, PollInterval: 20 * time.Millisecond},
		Shards:          []config.ShardConfig{{ID: "second", Database: second}},
		Assignments:     []topology.Assignment{{ModuleID: module, Namespace: "records", Policy: policy, InitialOwners: []string{"system", "second"}, Initialize: true}},
		AutoBalance:     &config.AutoBalanceConfig{Interval: 100 * time.Millisecond, Measurements: measurements, Scopes: []balancing.Scope{{Module: module, Namespace: "records", Policy: balancing.Config{Window: 2, MinWindowDuration: 100 * time.Millisecond, MaxSampleGap: 250 * time.Millisecond, MaxSampleAge: 2 * time.Second, Cooldown: time.Hour, HighWatermark: .8, MinImprovement: .1}}}},
	}
	runtime, secret, err := startTestRuntime(ctx, cfg)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	defer func() { measurements.unblock(); cancel(); _ = runtime.Close() }()
	measurements.mu.Lock()
	measurements.runtime = runtime
	measurements.mu.Unlock()
	session, err := runtime.authenticate(ctx, secret)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"coordinator", module} {
		if err = runtime.Registry().Register(name); err != nil {
			t.Fatal(err)
		}
	}
	store, err := runtime.Data().RegisterDataModule(ModuleDataDescriptor{ModuleID: module, Namespaces: []ModuleDataNamespace{{Name: "records", Mode: ModuleDataPersistent, Placement: policy, ScopeTypes: []string{"global"}}}})
	if err != nil {
		t.Fatal(err)
	}
	var moved []data.Key
	var independent data.Key
	for i := 0; (len(moved) < 12 || independent.RecordKey == "") && i < 1000; i++ {
		key := data.Key{Namespace: "records", ScopeType: "global", ScopeID: "all", RecordKey: fmt.Sprintf("k-%04d", i)}
		part, e := topology.PartitionFor(policy, key)
		if e != nil {
			t.Fatal(e)
		}
		if part == 0 && len(moved) < 12 {
			moved = append(moved, key)
		} else if part == 1 && independent.RecordKey == "" {
			independent = key
		} else {
			continue
		}
		if _, e = store.Put(ctx, key, data.Value{Payload: []byte(`{"n":1}`), PayloadVersion: 1}, ""); e != nil {
			t.Fatal(e)
		}
	}
	if len(moved) != 12 || independent.RecordKey == "" {
		t.Fatal("insufficient partition coverage")
	}
	err = runtime.startCoordinator(ctx, config.CoordinatorRuntimeConfig{CoreAdmission: admissioncoord.AdmissionPolicy{Freshness: admissioncoord.FreshnessPolicy{Mode: admissioncoord.KeepUntilComplete}, Mode: admissioncoord.AllowQueued, MaxPending: 10000}, Fingerprint: strings.Repeat("d", 64), InstanceLease: 9 * time.Second, HeartbeatInterval: time.Second, RetryBase: 20 * time.Millisecond, RetryMaximum: time.Second, MaxAttempts: 5, MaxWorkflowTasks: 2, MaxChildrenPerTask: 1, WorkflowRetention: time.Hour, ShutdownTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if err = runtime.activateCoordinator(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-measurements.copied:
	case <-ctx.Done():
		t.Fatal("no copied page before timeout")
	}
	measurements.mu.RLock()
	firstID := measurements.migration
	measurements.mu.RUnlock()
	record, err := store.Get(ctx, independent)
	if err != nil {
		t.Fatalf("independent read: %v", err)
	}
	if _, err = store.Put(ctx, independent, data.Value{Payload: []byte(`{"n":2}`), PayloadVersion: 1}, record.Revision); err != nil {
		t.Fatalf("independent write: %v", err)
	}
	switch reason {
	case "measurements_unavailable":
		measurements.unavailable.Store(true)
	case "stale_other_partition":
		measurements.staleOther.Store(true)
	default:
		measurements.overloaded.Store(false)
	}
	measurements.unblock()
	wait := func(condition func() (bool, error)) {
		t.Helper()
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		for {
			ok, e := condition()
			if e != nil {
				t.Fatal(e)
			}
			if ok {
				return
			}
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-ticker.C:
			}
		}
	}
	wait(func() (bool, error) {
		m, e := runtime.migrationStorage.Catalog.Load(ctx, firstID)
		return e == nil && m.Phase == topology.Cancelled, e
	})
	placement, err := runtime.Sharding().Placement(ctx, session, module, "records")
	if err != nil || placement.Generation != 1 || placement.Owners[0] != "system" {
		t.Fatalf("cancelled placement %+v %v", placement, err)
	}
	for _, key := range moved {
		if _, err = store.Get(ctx, key); err != nil {
			t.Fatalf("record after cancellation: %v", err)
		}
	}
	var stale int
	if err = runtime.migrationStorage.Shards.Get("second").QueryRow(ctx, `SELECT count(*) FROM data.records WHERE engine_id=$1 AND namespace=$2 AND scope_id=$3`, module, "records", "all").Scan(&stale); err != nil || stale != 1 {
		t.Fatalf("target cleanup count=%d error=%v", stale, err)
	}
	measurements.unavailable.Store(false)
	measurements.staleOther.Store(false)
	measurements.overloaded.Store(false)
	// Automatic IDs change at the next measurement window after cancellation.
	select {
	case <-time.After(2100 * time.Millisecond):
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	measurements.gated.Store(false)
	measurements.overloaded.Store(true)
	wait(func() (bool, error) {
		p, e := runtime.Sharding().Placement(ctx, session, module, "records")
		return e == nil && p.Generation == 2 && p.Owners[0] == "second", e
	})
	var secondID string
	if err = runtime.database.QueryRow(ctx, `SELECT migration_id FROM coordination.partition_migrations WHERE migration_id<>$1`, firstID).Scan(&secondID); err != nil {
		t.Fatal(err)
	}
	wait(func() (bool, error) {
		m, e := runtime.migrationStorage.Catalog.Load(ctx, secondID)
		return e == nil && m.Phase == topology.Finished, e
	})
	for _, key := range moved {
		if _, err = store.Get(ctx, key); err != nil {
			t.Fatalf("record after replan: %v", err)
		}
	}
	record, err = store.Get(ctx, independent)
	if err != nil || string(record.Payload) != `{"n":2}` {
		t.Fatalf("independent record=%s error=%v", record.Payload, err)
	}
}
