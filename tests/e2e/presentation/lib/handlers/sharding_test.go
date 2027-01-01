//go:build core_test_sources

package handlers

import (
	"context"
	"errors"
	"fmt"
	admissioncoord "github.com/Zubrium/core/v3/domain/coordination"
	shardingrpc "github.com/Zubrium/core/v3/presentation/rpc/sharding"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/application/balancing"
	app "github.com/Zubrium/core/v3/application/data"
	"github.com/Zubrium/core/v3/application/routing"
	"github.com/Zubrium/core/v3/domain/access"
	"github.com/Zubrium/core/v3/domain/data"
	"github.com/Zubrium/core/v3/domain/topology"
	"github.com/Zubrium/core/v3/infrastructure/db/repositories"
	"github.com/Zubrium/core/v3/presentation/lib/config"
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
	desc := ModuleDataDescriptor{ModuleID: m, Namespaces: []ModuleDataNamespace{{Name: "records", Mode: ModuleDataPersistent, Placement: policy, ScopeTypes: []string{"global"}, AllowPartialReads: true}}}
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
	partial, err := s.ListPartial(ctx, "records", "global", "one", nil, 2)
	if err != nil || partial.Complete || len(partial.MissingPartitions) == 0 || len(partial.Keys) != 2 || partial.Keys[0].RecordKey != "a" || partial.Keys[1].RecordKey != "c" {
		t.Fatalf("diagnostic complete=%v keys=%v missing=%d err=%v", partial.Complete, partial.Keys, len(partial.MissingPartitions), err)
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
	tx, err := r.database.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err = repositories.LockPlacement(ctx, tx, m, ns, 2); !errors.Is(err, topology.ErrStaleMap) {
		_ = tx.Rollback(ctx)
		t.Fatal(err)
	}
	if err = repositories.LockPlacement(ctx, tx, m, ns, 1); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatal(err)
	}
	if err = tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if err = c.Move(ctx, m, ns, 1, 1, "b", "c"); !errors.Is(err, topology.ErrMoveUnavailable) {
		t.Fatal(err)
	}
	got, err := c.Load(ctx, m, ns)
	if err != nil || got.Generation != 1 || got.Owners[1] != "b" {
		t.Fatalf("unexpected move: %v %v", got, err)
	}

	if _, err = r.database.Exec(ctx, "UPDATE coordination.placements SET manifest='{}' WHERE engine_id=$1", m); err != nil {
		t.Fatal(err)
	}
	if _, err = c.Load(ctx, m, ns); !errors.Is(err, topology.ErrInvalidMap) {
		t.Fatal(err)
	}
}

func TestRuntimeShardDirectory(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	for _, dir := range []string{"system", "second", "objects"} {
		if err := os.Mkdir(filepath.Join(root, dir), 0700); err != nil {
			t.Fatal(err)
		}
	}
	cfg := localStorageRuntimeConfig(filepath.Join(root, "system", "core.db"), config.ObjectStoreConfig{Type: "fs", Directory: filepath.Join(root, "objects")})
	second := cfg.Database
	second.SQLitePath = filepath.Join(root, "second", "core.db")
	const m = "engine.shard"
	policy := Placement{Strategy: "hash", Partitions: 2}
	for _, group := range []string{"shard_monitor", "shard_manage", "shard_balance", "shard_resources", "shard_coordinator", "shard_audit"} {
		cfg.AccessGroups[group] = access.LevelWrite
	}
	cfg.Sharding = &config.ShardingConfig{Access: config.ShardingAccess{Monitoring: "shard_monitor", Shards: "shard_manage", Balancing: "shard_balance", Resources: "shard_resources", Coordinator: "shard_coordinator", Audit: "shard_audit"}, MigrationWorker: config.MigrationWorkerConfig{Concurrency: 1, PageRows: 100, PageBytes: 32 << 20, StepsPerTask: 10, LeaseDuration: time.Minute, TaskTimeout: time.Minute, PollInterval: time.Second}, MaxJournalChangeBytes: 16 << 20, SystemID: "system", Shards: []config.ShardConfig{{ID: "second", Database: second}}, Assignments: []topology.Assignment{{ModuleID: m, Namespace: "records", Policy: policy, InitialOwners: []string{"system", "second"}, Initialize: true}}}
	desc := ModuleDataDescriptor{ModuleID: m, Namespaces: []ModuleDataNamespace{{Name: "records", Mode: ModuleDataPersistent, Placement: policy, ScopeTypes: []string{"global"}}}}
	start := func() (*Runtime, *ModuleDataStore) {
		r, _, err := startTestRuntime(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = r.Close() })
		if err = r.Registry().Register(m); err != nil {
			t.Fatal(err)
		}
		wrong := desc
		wrong.Namespaces = append([]ModuleDataNamespace(nil), desc.Namespaces...)
		wrong.Namespaces[0].Placement.Strategy = "affinity"
		if _, err = r.Data().RegisterDataModule(wrong); !errors.Is(err, routing.ErrPlacement) {
			t.Fatalf("mismatched policy: %v", err)
		}
		s, err := r.Data().RegisterDataModule(desc)
		if err != nil {
			t.Fatal(err)
		}
		return r, s
	}
	bad := second
	bad.SQLitePath = filepath.Join(root, "second")
	cfg.Sharding.Shards[0].Database = bad
	if r, _, err := startTestRuntime(ctx, cfg); err == nil {
		_ = r.Close()
		t.Fatal("opened directory as database")
	}
	cfg.Sharding.Shards[0].Database = second
	r, s := start()
	key := func(k string) data.Key {
		return data.Key{Namespace: "records", ScopeType: "global", ScopeID: "one", RecordKey: k}
	}
	for _, k := range []string{"a", "d"} {
		if _, err := s.Put(ctx, key(k), data.Value{Payload: []byte("{}"), PayloadVersion: 1}, ""); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := r.moduleDataRepository.Get(ctx, m, key("a")); !errors.Is(err, data.ErrNotFound) {
		t.Fatalf("unexpected system copy: %v", err)
	}
	if _, err := r.moduleDataRepository.Get(ctx, m, key("d")); err != nil {
		t.Fatal(err)
	}
	closed := make(chan error, 4)
	for range 4 {
		go func(rt *Runtime) { closed <- rt.Close() }(r)
	}
	for range 4 {
		if err := <-closed; err != nil {
			t.Fatal(err)
		}
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	if r.valid() == nil {
		t.Fatal("closed runtime is valid")
	}
	cfg.Sharding.Assignments[0].InitialOwners = []string{"second", "system"}
	r, s = start()
	for _, k := range []string{"a", "d"} {
		if _, err := s.Get(ctx, key(k)); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	standalone := cfg
	standalone.Sharding = nil
	if rt, _, err := startTestRuntime(ctx, standalone); !errors.Is(err, routing.ErrPlacement) {
		if rt != nil {
			_ = rt.Close()
		}
		t.Fatalf("catalog bypass %v", err)
	}
	missing := filepath.Join(root, "second", "missing.db")
	cfg.Sharding.Shards[0].Database.SQLitePath = missing
	if rt, _, err := startTestRuntime(ctx, cfg); err == nil {
		_ = rt.Close()
		t.Fatal("missing database silently recreated")
	}
	if _, err := os.Stat(missing); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unexpected replacement %v", err)
	}
	cfg.Sharding.Shards[0].Database = second
	cfg.Sharding.Assignments[0].InitialOwners = nil
	cfg.Sharding.Assignments[0].Initialize = false
	cfg.Sharding.Shards = nil
	if r, _, err := startTestRuntime(ctx, cfg); !errors.Is(err, routing.ErrPlacement) {
		if r != nil {
			_ = r.Close()
		}
		t.Fatalf("missing shard: %v", err)
	}
	cfg.Sharding.Shards = []config.ShardConfig{{ID: "second", Database: second}}
	_, s = start()
	if _, err := s.Get(ctx, key("a")); err != nil {
		t.Fatal(err)
	}
}

func TestSQLiteShardMigrationCoordinatorAcceptance(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	root := t.TempDir()
	for _, dir := range []string{"system", "second", "objects"} {
		if err := os.Mkdir(filepath.Join(root, dir), 0700); err != nil {
			t.Fatal(err)
		}
	}
	cfg := localStorageRuntimeConfig(filepath.Join(root, "system", "core.db"), config.ObjectStoreConfig{Type: "fs", Directory: filepath.Join(root, "objects")})
	second := cfg.Database
	second.SQLitePath = filepath.Join(root, "second", "core.db")
	groups := config.ShardingAccess{Monitoring: "shard_monitor", Shards: "shard_manage", Balancing: "shard_balance", Resources: "shard_resources", Coordinator: "shard_coordinator", Audit: "shard_audit"}
	for _, g := range []string{groups.Monitoring, groups.Shards, groups.Balancing, groups.Resources, groups.Coordinator, groups.Audit} {
		cfg.AccessGroups[g] = access.LevelWrite
	}
	policy := topology.Placement{Strategy: topology.Hash, Partitions: 2}
	const module = "engine.shard"
	cfg.Sharding = &config.ShardingConfig{Access: groups, MaxJournalChangeBytes: 16 << 20, SystemID: "system",
		MigrationWorker: config.MigrationWorkerConfig{Concurrency: 1, PageRows: 1, PageBytes: 32 << 20, StepsPerTask: 1, LeaseDuration: 6 * time.Second, TaskTimeout: 3 * time.Second, PollInterval: 20 * time.Millisecond},
		Shards:          []config.ShardConfig{{ID: "second", Database: second}},
		Assignments:     []topology.Assignment{{ModuleID: module, Namespace: "records", Policy: policy, InitialOwners: []string{"system", "second"}, Initialize: true}}}
	if err := cfg.ValidateSettings(); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		init   bool
		owners []string
	}{
		{false, []string{"system", "second"}}, {true, nil}, {true, []string{"system", "missing"}},
	} {
		a := cfg.Sharding.Assignments[0]
		a.Initialize, a.InitialOwners = test.init, test.owners
		sharding := *cfg.Sharding
		sharding.Assignments = []topology.Assignment{a}
		invalid := cfg
		invalid.Sharding = &sharding
		if err := invalid.ValidateSettings(); err == nil {
			t.Fatalf("invalid assignment accepted: %+v", test)
		}
	}
	runtime, secret, err := startTestRuntime(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.Close()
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
	var keys []data.Key
	for i := 0; len(keys) < 3 && i < 100; i++ {
		k := data.Key{Namespace: "records", ScopeType: "global", ScopeID: "all", RecordKey: fmt.Sprintf("key-%d", i)}
		part, e := topology.PartitionFor(policy, k)
		if e != nil {
			t.Fatal(e)
		}
		if part == 0 {
			keys = append(keys, k)
		}
	}
	if len(keys) != 3 {
		t.Fatal("no partition keys")
	}
	for _, k := range keys {
		if _, err = store.Put(ctx, k, data.Value{Payload: []byte(`{"ok":true}`), PayloadVersion: 1}, ""); err != nil {
			t.Fatal(err)
		}
	}
	if err = runtime.startCoordinator(ctx, config.CoordinatorRuntimeConfig{CoreAdmission: admissioncoord.AdmissionPolicy{Freshness: admissioncoord.FreshnessPolicy{Mode: admissioncoord.KeepUntilComplete}, Mode: admissioncoord.AllowQueued, MaxPending: 10000}, Fingerprint: strings.Repeat("d", 64), InstanceLease: 9 * time.Second, HeartbeatInterval: time.Second,
		RetryBase: 20 * time.Millisecond, RetryMaximum: time.Second, MaxAttempts: 5, MaxWorkflowTasks: 2, MaxChildrenPerTask: 2, WorkflowRetention: time.Hour, ShutdownTimeout: 5 * time.Second}); err != nil {
		t.Fatal(err)
	}
	if err = runtime.activateCoordinator(ctx); err != nil {
		t.Fatal(err)
	}
	handler := shardingrpc.New(runtime.ShardingRPC())
	checkHTTP := func(method, path, body, credential, cookie string, want int) {
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		if credential != "" {
			req.Header.Set("Authorization", "Bearer "+credential)
		}
		if cookie != "" {
			req.Header.Set("Cookie", cookie)
		}
		if method == http.MethodPost {
			req.Header.Set("Content-Type", "application/json")
		}
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != want {
			t.Fatalf("HTTP %s %s: %d %s", method, path, rec.Code, rec.Body.String())
		}
	}
	checkHTTP(http.MethodGet, "/core/sharding/coordinator-pools", "", "", "", 401)
	checkHTTP(http.MethodGet, "/core/sharding/coordinator-pools", "", secret, "", 200)
	checkHTTP(http.MethodGet, "/core/sharding/placement?module=engine.shard&namespace=records", "", "", "", 401)
	checkHTTP(http.MethodGet, "/core/sharding/placement?module=engine.shard&namespace=records", "", secret, "session=x", 401)
	checkHTTP(http.MethodGet, "/core/sharding/placement?module=engine.shard&namespace=records", "", secret, "", 200)
	checkHTTP(http.MethodPost, "/core/sharding/migrations", `{"unknown":true}`, secret, "", 400)
	const balancePath = "/core/sharding/balancing"
	id, reader, e := runtime.IdentityAdmin().CreatePrincipal(ctx, session, "balance observer", nil)
	if e != nil {
		t.Fatal(e)
	}
	checkHTTP(http.MethodGet, balancePath, "", reader, "", 403)
	if e = runtime.IdentityAdmin().SetGroupAccess(ctx, session, id, groups.Balancing, access.LevelRead); e != nil {
		t.Fatal(e)
	}
	checkHTTP(http.MethodGet, balancePath, "", reader, "", 200)
	checkHTTP(http.MethodPost, balancePath, `{"enabled":false}`, reader, "", 403)
	checkHTTP(http.MethodGet, "/core/sharding/resources", "", reader, "", 403)
	checkHTTP(http.MethodGet, "/core/sharding/resources", "", secret, "", 200)
	for _, bad := range []string{`{}`, `{"enabled":null}`, `{"enabled":false,"enabled":true}`, `{"enabled":false}{}`, `{"enabled":"false"}`} {
		checkHTTP(http.MethodPost, balancePath, bad, secret, "", 400)
	}
	if enabled, e := runtime.Sharding().Balancing(ctx, session); e != nil || !enabled {
		t.Fatalf("invalid request changed state %v", e)
	}
	checkHTTP(http.MethodPost, balancePath, `{"enabled":false}`, secret, "", 200)
	request := MigrationRequest{Module: module, Namespace: "records", Partition: 0, Generation: 1, Source: "system", Target: "second", IdempotencyKey: "migration-acceptance"}
	if _, err = runtime.Sharding().StartMigration(ctx, Session{}, request); err == nil {
		t.Fatal("unauthenticated migration")
	}
	for _, enabled := range []bool{false, false} {
		if err := runtime.Sharding().SetBalancing(ctx, session, enabled); err != nil {
			t.Fatal(err)
		}
		if got, e := runtime.Sharding().Balancing(ctx, session); e != nil || got != enabled {
			t.Fatalf("balance=%v err=%v", got, e)
		}
	}
	receipt, err := runtime.Sharding().StartMigration(ctx, session, request)
	if err != nil || !receipt.Created {
		t.Fatalf("start %+v %v", receipt, err)
	}
	again, err := runtime.Sharding().StartMigration(ctx, session, request)
	if err != nil || again.Created || again.WorkflowID != receipt.WorkflowID {
		t.Fatalf("retry %+v %v", again, err)
	}
	client, e := runtime.newWorkflowClient("core.partition")
	if e != nil {
		t.Fatal(e)
	}
	for {
		placement, e := runtime.Sharding().Placement(ctx, session, module, "records")
		if e != nil {
			t.Fatal(e)
		}
		workflow, e := client.Get(ctx, receipt.WorkflowID)
		if e != nil {
			t.Fatal(e)
		}
		if workflow.State == "failed" {
			t.Fatalf("workflow failed %+v", workflow)
		}
		if placement.Generation == 2 && workflow.State == "succeeded" {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
	var taskCount int
	if e = runtime.database.QueryRow(ctx, `SELECT count(*) FROM coordination.tasks WHERE workflow_id=$1`, receipt.WorkflowID).Scan(&taskCount); e != nil || taskCount != 1 {
		t.Fatalf("migration task count=%d error=%v", taskCount, e)
	}
	for _, k := range keys {
		if _, err = store.Get(ctx, k); err != nil {
			t.Fatalf("read moved %v", err)
		}
	}
	audit, e := runtime.Sharding().ShardAudit(ctx, session, nil, 100)
	if e != nil {
		t.Fatal(e)
	}
	actions := map[string]int{}
	for _, event := range audit {
		actions[event.Action]++
	}
	if actions["balance_pause"] != 1 || actions["migrate"] != 1 {
		t.Fatalf("unexpected audit %v", actions)
	}
	if e = runtime.Close(); e != nil {
		t.Fatal(e)
	}
	cfg.Sharding.Assignments[0].Initialize = false
	cfg.Sharding.Assignments[0].InitialOwners = nil
	restarted, _, e := startTestRuntime(ctx, cfg)
	if e != nil {
		t.Fatal(e)
	}
	defer restarted.Close()
	current, e := restarted.authenticate(ctx, secret)
	if e != nil {
		t.Fatal(e)
	}
	if enabled, e := restarted.Sharding().Balancing(ctx, current); e != nil || enabled {
		t.Fatalf("pause lost after restart %v", e)
	}
	if e = restarted.Sharding().SetBalancing(ctx, current, true); e != nil {
		t.Fatal(e)
	}
	if enabled, e := restarted.Sharding().Balancing(ctx, current); e != nil || !enabled {
		t.Fatalf("resume failed %v", e)
	}

}

func TestSQLiteAutomaticBalanceMigratesPartition(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	root := t.TempDir()
	for _, dir := range []string{"system", "second", "objects"} {
		if err := os.Mkdir(filepath.Join(root, dir), 0700); err != nil {
			t.Fatal(err)
		}
	}
	cfg := localStorageRuntimeConfig(filepath.Join(root, "system", "core.db"), config.ObjectStoreConfig{Type: "fs", Directory: filepath.Join(root, "objects")})
	second := cfg.Database
	second.SQLitePath = filepath.Join(root, "second", "core.db")
	groups := config.ShardingAccess{Monitoring: "shard_monitor", Shards: "shard_manage", Balancing: "shard_balance", Resources: "shard_resources", Coordinator: "shard_coordinator", Audit: "shard_audit"}
	for _, g := range []string{groups.Monitoring, groups.Shards, groups.Balancing, groups.Resources, groups.Coordinator, groups.Audit} {
		cfg.AccessGroups[g] = access.LevelWrite
	}
	policy := topology.Placement{Strategy: topology.Hash, Partitions: 2}
	const module = "engine.shard"
	cfg.Sharding = &config.ShardingConfig{Access: groups, MaxJournalChangeBytes: 16 << 20, SystemID: "system",
		MigrationWorker: config.MigrationWorkerConfig{Concurrency: 1, PageRows: 1, PageBytes: 32 << 20, StepsPerTask: 1, LeaseDuration: 6 * time.Second, TaskTimeout: 3 * time.Second, PollInterval: 20 * time.Millisecond},
		Shards:          []config.ShardConfig{{ID: "second", Database: second}},
		Assignments:     []topology.Assignment{{ModuleID: module, Namespace: "records", Policy: policy, InitialOwners: []string{"system", "second"}, Initialize: true}}}
	measurements := testBalanceMeasurements{at: time.Now().Add(-time.Second)}
	cfg.Sharding.AutoBalance = &config.AutoBalanceConfig{Interval: 30 * time.Millisecond, Measurements: measurements,
		Scopes: []balancing.Scope{{Module: module, Namespace: "records", Policy: balancing.Config{Window: 2, MinWindowDuration: 500 * time.Millisecond, MaxSampleGap: 2 * time.Second, MaxSampleAge: time.Minute, Cooldown: time.Hour, HighWatermark: .8, MinImprovement: .1}}}}
	runtime, secret, err := startTestRuntime(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.Close()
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
	var keys []data.Key
	for i := 0; len(keys) < 3 && i < 100; i++ {
		k := data.Key{Namespace: "records", ScopeType: "global", ScopeID: "all", RecordKey: fmt.Sprintf("key-%d", i)}
		part, e := topology.PartitionFor(policy, k)
		if e != nil {
			t.Fatal(e)
		}
		if part == 0 {
			keys = append(keys, k)
		}
	}
	if len(keys) != 3 {
		t.Fatal("no partition keys")
	}
	for _, k := range keys {
		if _, err = store.Put(ctx, k, data.Value{Payload: []byte(`{"ok":true}`), PayloadVersion: 1}, ""); err != nil {
			t.Fatal(err)
		}
	}
	if err = runtime.startCoordinator(ctx, config.CoordinatorRuntimeConfig{CoreAdmission: admissioncoord.AdmissionPolicy{Freshness: admissioncoord.FreshnessPolicy{Mode: admissioncoord.KeepUntilComplete}, Mode: admissioncoord.AllowQueued, MaxPending: 10000}, Fingerprint: strings.Repeat("d", 64), InstanceLease: 9 * time.Second, HeartbeatInterval: time.Second,
		RetryBase: 20 * time.Millisecond, RetryMaximum: time.Second, MaxAttempts: 5, MaxWorkflowTasks: 100, MaxChildrenPerTask: 2, WorkflowRetention: time.Hour, ShutdownTimeout: 5 * time.Second}); err != nil {
		t.Fatal(err)
	}
	if err = runtime.activateCoordinator(ctx); err != nil {
		t.Fatal(err)
	}
	for {
		placement, err := runtime.Sharding().Placement(ctx, session, module, "records")
		if err != nil {
			t.Fatal(err)
		}
		if placement.Generation == 2 && placement.Owners[0] == "second" {
			var migrationID string
			if err = runtime.database.QueryRow(ctx, `SELECT migration_id FROM coordination.partition_migrations`).Scan(&migrationID); err != nil {
				t.Fatal(err)
			}
			migration, err := runtime.migrationStorage.Catalog.Load(ctx, migrationID)
			if err != nil {
				t.Fatal(err)
			}
			if migration.Phase == topology.Finished {
				break
			}
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
	for _, k := range keys {
		if _, err = store.Get(ctx, k); err != nil {
			t.Fatalf("read moved: %v", err)
		}
	}
}

type testBalanceMeasurements struct{ at time.Time }

func (s testBalanceMeasurements) Snapshot(_ context.Context, _, ns string) (balancing.Snapshot, error) {
	a, b := balancing.Shard{ID: "system"}, balancing.Shard{ID: "second"}
	var x, y, d balancing.Vector
	for i := range a.Capacity {
		a.Resources[i] = "system"
		b.Resources[i] = "second"
		a.Capacity[i] = 100
		b.Capacity[i] = 100
		x[i] = 90
		y[i] = 10
		d[i] = 30
	}
	return balancing.Snapshot{Shards: []balancing.Shard{a, b}, Samples: []balancing.Sample{{At: s.at.Add(-time.Second), Shard: "system", Usage: x, Present: balancing.AllMetrics}, {At: s.at, Shard: "system", Usage: x, Present: balancing.AllMetrics}, {At: s.at.Add(-time.Second), Shard: "second", Usage: y, Present: balancing.AllMetrics}, {At: s.at, Shard: "second", Usage: y, Present: balancing.AllMetrics}}, Partitions: []balancing.Partition{{Namespace: ns, ID: 0, Owner: "system", Generation: 1, Demand: d, Present: balancing.AllMetrics}, {Namespace: ns, ID: 1, Owner: "second", Generation: 1, Present: balancing.AllMetrics}}}, nil
}
