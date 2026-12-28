//go:build core_test_sources

package repositories

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/application/coordination"
	"github.com/Zubrium/core/v3/application/routing"
	"github.com/Zubrium/core/v3/domain/data"
	"github.com/Zubrium/core/v3/domain/topology"
	"github.com/Zubrium/core/v3/infrastructure/db"
	sqliteadapter "github.com/Zubrium/core/v3/infrastructure/db/adapters/sqlite"
)

func TestSQLitePartitionJournalRecovery(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	cfg := sqliteadapter.SQLiteConfig{Path: filepath.Join(dir, "journal.db"), MaxConnections: 4, BusyTimeout: time.Second}
	open := func() *sqliteadapter.SQLiteDatabase {
		d, err := sqliteadapter.OpenSQLite(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	database := open()
	defer func() {
		if database != nil {
			_ = database.Close()
		}
	}()
	pool := database.RelationalPool()
	m := topology.Migration{ID: "move_1", Module: "test", Namespace: "records", Partition: 0, Generation: 1, Source: "one", Target: "two", Phase: topology.Copying}
	journal := PartitionJournal{Pool: pool, MaxChangeBytes: 1024}
	if err := journal.Open(ctx, m); err != nil {
		t.Fatal(err)
	}
	if err := journal.Open(ctx, m); err != nil {
		t.Fatal(err)
	}
	other := m
	other.Target = "three"
	if err := journal.Open(ctx, other); !errors.Is(err, topology.ErrMigrationState) {
		t.Fatalf("identity: %v", err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = journal.Append(ctx, tx, m, topology.Change{Key: "a", Record: []byte(`{"n":1}`)}); err != nil {
		t.Fatal(err)
	}
	if err = tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for i, c := range []topology.Change{{Key: "a", Record: []byte(`{"n":1}`)}, {Key: "a", Deleted: true}} {
		seq, e := journal.Append(ctx, tx, m, c)
		if e != nil || seq != int64(i+1) {
			t.Fatalf("append %d %v", seq, e)
		}
	}
	if err = tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	changes, err := journal.Read(ctx, m, 0, 10)
	if err != nil || len(changes) != 2 || !changes[1].Deleted || len(changes[1].Record) != 0 {
		t.Fatalf("read %+v %v", changes, err)
	}
	failure := errors.New("injected")
	if _, err = pool.Exec(ctx, `UPDATE coordination.partition_streams SET copy_complete=1 WHERE migration_id=$1`, m.ID); err != nil {
		t.Fatal(err)
	}
	replay := ReplayJournal{Journal: journal, Migration: m, ApplyChange: func(ctx context.Context, tx db.Tx, c topology.Change) error {
		_, err := tx.Exec(ctx, `UPDATE coordination.partition_streams SET last_sequence=last_sequence+1 WHERE migration_id=$1`, m.ID)
		if err != nil {
			return err
		}
		return failure
	}}
	if _, err = coordinator.Replay(ctx, replay, m.ID, changes); !errors.Is(err, failure) {
		t.Fatalf("rollback: %v", err)
	}
	cursor, err := replay.Cursor(ctx, m.ID)
	if err != nil || cursor != 0 {
		t.Fatalf("cursor %d %v", cursor, err)
	}
	var last int64
	if err = pool.QueryRow(ctx, `SELECT last_sequence FROM coordination.partition_streams WHERE migration_id=$1`, m.ID).Scan(&last); err != nil || last != 2 {
		t.Fatalf("rolled back write %d %v", last, err)
	}
	replay.ApplyChange = func(context.Context, db.Tx, topology.Change) error { return nil }
	if n, err := coordinator.Replay(ctx, replay, m.ID, changes); err != nil || n != 2 {
		t.Fatalf("replay %d %v", n, err)
	}
	if ok, err := replay.Apply(ctx, m.ID, 0, changes); err != nil || ok {
		t.Fatalf("stale CAS %v %v", ok, err)
	}
	if err = database.Close(); err != nil {
		t.Fatal(err)
	}
	database = nil
	database = open()
	journal.Pool = database.RelationalPool()
	replay.Journal = journal
	if n, err := coordinator.Replay(ctx, replay, m.ID, changes); err != nil || n != 2 {
		t.Fatalf("restart %d %v", n, err)
	}
}

func TestSQLitePartitionFenceTransitions(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	database, err := sqliteadapter.OpenSQLite(ctx, sqliteadapter.SQLiteConfig{Path: filepath.Join(dir, "fences.db"), MaxConnections: 4, BusyTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	pool := database.RelationalPool()
	fences := PartitionFences{Pool: pool}
	active := LocalFence{Module: "test", Namespace: "records", Partition: 0, Generation: 1, State: FenceActive}
	if err = fences.Provision(ctx, active); err != nil {
		t.Fatal(err)
	}
	if err = fences.Provision(ctx, active); !errors.Is(err, topology.ErrStaleMap) {
		t.Fatalf("duplicate %v", err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	locked, err := fences.Lock(ctx, tx, active)
	if err != nil || locked.State != FenceActive {
		t.Fatalf("lock %+v %v", locked, err)
	}
	if err = tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err = fences.Transition(ctx, active, FenceCopying, "move"); err != nil {
		t.Fatal(err)
	}
	if err = fences.Transition(ctx, active, FenceCopying, "other"); !errors.Is(err, topology.ErrStaleMap) {
		t.Fatalf("stale transition %v", err)
	}
	copying, err := fences.Load(ctx, active)
	if err != nil || copying.State != FenceCopying {
		t.Fatalf("load %+v %v", copying, err)
	}
	if err = fences.Transition(ctx, copying, FenceFenced, "other"); !errors.Is(err, topology.ErrMigrationState) {
		t.Fatalf("wrong migration %v", err)
	}
	if err = fences.Transition(ctx, copying, FenceFenced, "move"); err != nil {
		t.Fatal(err)
	}
	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = fences.Lock(ctx, tx, active); !errors.Is(err, topology.ErrStaleMap) {
		t.Fatalf("fenced writer %v", err)
	}
	_ = tx.Rollback(ctx)
	fenced, err := fences.Load(ctx, active)
	if err != nil {
		t.Fatal(err)
	}
	if err = fences.Transition(ctx, fenced, FenceRetired, "move"); err != nil {
		t.Fatal(err)
	}
	if err = fences.Transition(ctx, fenced, FenceActive, "move"); !errors.Is(err, topology.ErrMigrationState) {
		t.Fatalf("resurrection %v", err)
	}
}

func TestSQLiteFencedRepositoryCaptureAndRejection(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	database, err := sqliteadapter.OpenSQLite(ctx, sqliteadapter.SQLiteConfig{Path: filepath.Join(dir, "fenced.db"), MaxConnections: 4, BusyTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	pool := database.RelationalPool()
	fences := PartitionFences{Pool: pool}
	f := LocalFence{Module: "test", Namespace: "records", Partition: 0, Generation: 1, State: FenceActive}
	if err = fences.Provision(ctx, f); err != nil {
		t.Fatal(err)
	}
	m := topology.Migration{ID: "move", Module: f.Module, Namespace: f.Namespace, Partition: 0, Generation: 1, Source: "one", Target: "two", Phase: topology.Copying}
	journal := PartitionJournal{Pool: pool, MaxChangeBytes: 4096}
	if err = journal.Open(ctx, m); err != nil {
		t.Fatal(err)
	}
	repo := FencedPartitionRepository{ModuleDataRepository: ModuleDataRepository{Pool: pool}, Fence: f, Policy: topology.Placement{Strategy: topology.Single, Partitions: 1}, Shard: "one", Journal: journal}
	k := data.Key{Namespace: "records", ScopeType: "item", ScopeID: "a", RecordKey: "one"}
	v := data.Value{Payload: []byte(`{"n":1}`), PayloadVersion: 1}
	rec, err := repo.Put(ctx, "test", k, v, "", 1024, 1024)
	if err != nil {
		t.Fatal(err)
	}
	if err = fences.Transition(ctx, f, FenceCopying, m.ID); err != nil {
		t.Fatal(err)
	}
	rec, err = repo.Put(ctx, "test", k, v, rec.Revision, 1024, 1024)
	if err != nil {
		t.Fatal(err)
	}
	bad := repo
	bad.Journal.MaxChangeBytes = 1
	if _, e := bad.Put(ctx, "test", k, v, rec.Revision, 1024, 1024); e == nil {
		t.Fatal("expected journal failure")
	}
	current, e := repo.Get(ctx, "test", k)
	if e != nil || current.Revision != rec.Revision {
		t.Fatalf("rollback %+v %v", current, e)
	}
	changes, err := journal.Read(ctx, m, 0, 10)
	if err != nil || len(changes) != 1 {
		t.Fatalf("capture %+v %v", changes, err)
	}
	copying, err := fences.Load(ctx, f)
	if err != nil {
		t.Fatal(err)
	}
	if err = fences.Transition(ctx, copying, FenceFenced, m.ID); err != nil {
		t.Fatal(err)
	}
	if _, err = repo.Put(ctx, "test", k, v, rec.Revision, 1024, 1024); !errors.Is(err, topology.ErrStaleMap) {
		t.Fatalf("write after fence: %v", err)
	}
	if _, err = repo.Get(ctx, "test", k); !errors.Is(err, topology.ErrStaleMap) {
		t.Fatalf("read after fence: %v", err)
	}
}

func TestSQLitePartitionImagePreservesRevision(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	database, err := sqliteadapter.OpenSQLite(ctx, sqliteadapter.SQLiteConfig{Path: filepath.Join(dir, "target.db"), MaxConnections: 4, BusyTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	pool := database.RelationalPool()
	m := topology.Migration{ID: "move", Module: "test", Namespace: "records", Partition: 0, Generation: 1, Source: "one", Target: "two", Phase: topology.Copying}
	fences := PartitionFences{Pool: pool}
	standby := LocalFence{Module: m.Module, Namespace: m.Namespace, Partition: 0, Generation: 2, State: FenceStandby, MigrationID: m.ID}
	if err = fences.Provision(ctx, standby); err != nil {
		t.Fatal(err)
	}
	journal := PartitionJournal{Pool: pool, MaxChangeBytes: 4096}
	if err = journal.Open(ctx, m); err != nil {
		t.Fatal(err)
	}
	policy := topology.Placement{Strategy: topology.Single, Partitions: 1}
	key := data.Key{Namespace: "records", ScopeType: "item", ScopeID: "a", RecordKey: "one"}
	keyJSON, _ := json.Marshal(key)
	rev, _ := data.PersistentRevision(500)
	now := time.Now().UTC().Truncate(time.Microsecond)
	image := data.Record{Payload: []byte(`{"n":1}`), PayloadVersion: 1, IndexData: []byte(`{}`), Revision: rev, CreatedAt: now, UpdatedAt: now}
	raw, err := json.Marshal(image)
	if err != nil {
		t.Fatal(err)
	}
	change := topology.Change{Sequence: 1, Key: string(keyJSON), Record: raw}
	applier := PartitionImageApplier{Migration: m, Policy: policy, Shard: "two"}
	if ok, e := CopyJournalPage(ctx, journal, m, applier, "", CopyPage{Complete: true}, 4096); e != nil || !ok {
		t.Fatalf("copy completion %v %v", ok, e)
	}
	replay := ReplayJournal{Journal: journal, Migration: m, ApplyChange: applier.Apply}
	bad := change
	bad.Key = `{"Namespace":"other"}`
	if _, err = coordinator.Replay(ctx, replay, m.ID, []topology.Change{bad}); !errors.Is(err, topology.ErrJournal) {
		t.Fatalf("invalid key %v", err)
	}
	if n, err := coordinator.Replay(ctx, replay, m.ID, []topology.Change{change}); err != nil || n != 1 {
		t.Fatalf("replay %d %v", n, err)
	}
	if err = fences.Transition(ctx, standby, FenceActive, m.ID); err != nil {
		t.Fatal(err)
	}
	active, err := fences.Load(ctx, standby)
	if err != nil {
		t.Fatal(err)
	}
	repo := FencedPartitionRepository{ModuleDataRepository: ModuleDataRepository{Pool: pool}, Fence: active, Policy: policy, Shard: "two", Journal: journal}
	stored, err := repo.Get(ctx, "test", key)
	if err != nil || stored.Revision != rev {
		t.Fatalf("image %+v %v", stored, err)
	}
	updated, err := repo.Put(ctx, "test", key, data.Value{Payload: []byte(`{"n":2}`), PayloadVersion: 1}, rev, 1024, 1024)
	if err != nil {
		t.Fatal(err)
	}
	n, _ := updated.Revision.Persistent()
	if n <= 500 {
		t.Fatalf("revision reused: %d", n)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err = applier.Apply(ctx, tx, change); !errors.Is(err, topology.ErrStaleMap) {
		t.Fatalf("active import %v", err)
	}
	_ = tx.Rollback(ctx)
}

func TestSQLiteMigrationCatalogDecision(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	database, err := sqliteadapter.OpenSQLite(ctx, sqliteadapter.SQLiteConfig{Path: filepath.Join(dir, "catalog.db"), MaxConnections: 4, BusyTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	pool := database.RelationalPool()
	placements := PlacementCatalog{Pool: pool}
	m := topology.Migration{ID: "move", Module: "test", Namespace: "records", Partition: 0, Generation: 1, Source: "one", Target: "two", Phase: topology.Copying}
	initial := topology.Map{Generation: 1, Policy: topology.Placement{Strategy: topology.Single, Partitions: 1}, Owners: []string{"one"}}
	if err = placements.Create(ctx, m.Module, m.Namespace, initial); err != nil {
		t.Fatal(err)
	}
	migrations := MigrationCatalog{Pool: pool}
	if err = migrations.Create(ctx, m); err != nil {
		t.Fatal(err)
	}
	other := m
	other.ID = "other"
	if err = migrations.Create(ctx, other); !errors.Is(err, topology.ErrStaleMap) {
		t.Fatalf("claim %v", err)
	}
	if _, err = migrations.Load(ctx, other.ID); !errors.Is(err, topology.ErrMigrationState) {
		t.Fatalf("partial create %v", err)
	}
	if err = migrations.Switch(ctx, m.ID); !errors.Is(err, topology.ErrMigrationState) {
		t.Fatalf("unfenced switch %v", err)
	}
	if err = migrations.Advance(ctx, m.ID, topology.Copying, topology.Fenced); err != nil {
		t.Fatal(err)
	}
	if err = migrations.Switch(ctx, m.ID); err != nil {
		t.Fatal(err)
	}
	got, err := placements.Load(ctx, m.Module, m.Namespace)
	if err != nil || got.Generation != 2 || got.Owners[0] != "two" {
		t.Fatalf("map %+v %v", got, err)
	}
	state, err := migrations.Load(ctx, m.ID)
	if err != nil || state.Phase != topology.Switched {
		t.Fatalf("state %+v %v", state, err)
	}
	if err = migrations.Switch(ctx, m.ID); !errors.Is(err, topology.ErrMigrationState) {
		t.Fatalf("repeat switch %v", err)
	}
	if err = migrations.Advance(ctx, m.ID, topology.Switched, topology.Finished); err != nil {
		t.Fatal(err)
	}
	other.Generation = 2
	other.Source = "two"
	other.Target = "one"
	if err = migrations.Create(ctx, other); err != nil {
		t.Fatalf("claim not released %v", err)
	}
}

func TestSQLitePartitionCopyConcurrentChanges(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	open := func(name string) *sqliteadapter.SQLiteDatabase {
		d, err := sqliteadapter.OpenSQLite(ctx, sqliteadapter.SQLiteConfig{Path: filepath.Join(dir, name), MaxConnections: 4, BusyTimeout: time.Second})
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	left, right := open("source.db"), open("target.db")
	defer left.Close()
	defer right.Close()
	source, target := left.RelationalPool(), right.RelationalPool()
	m := topology.Migration{ID: "copy", Module: "test", Namespace: "records", Partition: 0, Generation: 1, Source: "one", Target: "two", Phase: topology.Copying}
	policy := topology.Placement{Strategy: topology.Single, Partitions: 1}
	sf := LocalFence{Module: m.Module, Namespace: m.Namespace, Partition: 0, Generation: 1, State: FenceActive}
	tf := LocalFence{Module: m.Module, Namespace: m.Namespace, Partition: 0, Generation: 2, State: FenceStandby, MigrationID: m.ID}
	fs, ft := PartitionFences{Pool: source}, PartitionFences{Pool: target}
	if err := fs.Provision(ctx, sf); err != nil {
		t.Fatal(err)
	}
	if err := ft.Provision(ctx, tf); err != nil {
		t.Fatal(err)
	}
	sj, tj := PartitionJournal{Pool: source, MaxChangeBytes: 4096}, PartitionJournal{Pool: target, MaxChangeBytes: 4096}
	if err := sj.Open(ctx, m); err != nil {
		t.Fatal(err)
	}
	if err := tj.Open(ctx, m); err != nil {
		t.Fatal(err)
	}
	repo := FencedPartitionRepository{ModuleDataRepository: ModuleDataRepository{Pool: source}, Fence: sf, Policy: policy, Shard: "one", Journal: sj}
	key := func(k string) data.Key {
		return data.Key{Namespace: m.Namespace, ScopeType: "item", ScopeID: "a", RecordKey: k}
	}
	value := data.Value{Payload: []byte(`{"n":1}`), PayloadVersion: 1}
	records := map[string]data.Record{}
	for _, k := range []string{"a", "b", "c"} {
		r, err := repo.Put(ctx, m.Module, key(k), value, "", 1024, 1024)
		if err != nil {
			t.Fatal(err)
		}
		records[k] = r
	}
	if err := fs.Transition(ctx, sf, FenceCopying, m.ID); err != nil {
		t.Fatal(err)
	}
	scanner := PartitionSource{Pool: source, Shard: "one", MaxChangeBytes: 4096, MaxPageBytes: 8192}
	applier := PartitionImageApplier{Migration: m, Policy: policy, Shard: "two"}
	cursor := ""
	for i := 0; i < 10; i++ {
		page, err := scanner.Page(ctx, m, policy, cursor, 1)
		if err != nil {
			t.Fatal(err)
		}
		ok, err := CopyJournalPage(ctx, tj, m, applier, cursor, page, 8192)
		if err != nil || !ok {
			t.Fatalf("copy %v %v", ok, err)
		}
		if i == 0 {
			if _, err = repo.Put(ctx, m.Module, key("a"), data.Value{Payload: []byte(`{"n":2}`), PayloadVersion: 1}, records["a"].Revision, 1024, 1024); err != nil {
				t.Fatal(err)
			}
			if err = repo.Delete(ctx, m.Module, key("b"), records["b"].Revision); err != nil {
				t.Fatal(err)
			}
			if _, err = repo.Put(ctx, m.Module, key("0"), value, "", 1024, 1024); err != nil {
				t.Fatal(err)
			}
		}
		cursor = page.Next
		if page.Complete {
			break
		}
		if i == 9 {
			t.Fatal("copy did not finish")
		}
	}
	if _, done, err := tj.CopyProgress(ctx, m); err != nil || !done {
		t.Fatalf("progress %v %v", done, err)
	}
	copying, err := fs.Load(ctx, sf)
	if err != nil {
		t.Fatal(err)
	}
	if err = fs.Transition(ctx, copying, FenceFenced, m.ID); err != nil {
		t.Fatal(err)
	}
	changes, err := sj.Read(ctx, m, 0, 10)
	if err != nil || len(changes) != 3 {
		t.Fatalf("journal %+v %v", changes, err)
	}
	replay := ReplayJournal{Journal: tj, Migration: m, ApplyChange: applier.Apply}
	if n, err := coordinator.Replay(ctx, replay, m.ID, changes); err != nil || n != 3 {
		t.Fatalf("replay %d %v", n, err)
	}
	if err = ft.Transition(ctx, tf, FenceActive, m.ID); err != nil {
		t.Fatal(err)
	}
	active, err := ft.Load(ctx, tf)
	if err != nil {
		t.Fatal(err)
	}
	dst := FencedPartitionRepository{ModuleDataRepository: ModuleDataRepository{Pool: target}, Fence: active, Policy: policy, Shard: "two", Journal: tj}
	for _, k := range []string{"0", "a", "c"} {
		if _, err = dst.Get(ctx, m.Module, key(k)); err != nil {
			t.Fatalf("missing %s %v", k, err)
		}
	}
	if _, err = dst.Get(ctx, m.Module, key("b")); !errors.Is(err, data.ErrNotFound) {
		t.Fatalf("deleted record %v", err)
	}
	a, err := dst.Get(ctx, m.Module, key("a"))
	if err != nil || string(a.Payload) != `{"n":2}` {
		t.Fatalf("updated %+v %v", a, err)
	}
}

func TestSQLitePartitionMigrationWorkflowRecovery(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	open := func(name string) *sqliteadapter.SQLiteDatabase {
		d, err := sqliteadapter.OpenSQLite(ctx, sqliteadapter.SQLiteConfig{Path: filepath.Join(dir, name), MaxConnections: 4, BusyTimeout: time.Second})
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	catalogDB, sourceDB, targetDB := open("catalog.db"), open("source.db"), open("target.db")
	defer catalogDB.Close()
	defer sourceDB.Close()
	defer targetDB.Close()
	catalog, source, target := catalogDB.RelationalPool(), sourceDB.RelationalPool(), targetDB.RelationalPool()
	testPartitionMigrationWorkflow(t, catalog, source, target)
}

func testPartitionMigrationWorkflow(t *testing.T, catalog, source, target db.Pool) {
	t.Helper()
	ctx := context.Background()
	m := topology.Migration{ID: "workflow", Module: "test", Namespace: "records", Partition: 0, Generation: 1, Source: "one", Target: "two", Phase: topology.Copying}
	policy := topology.Placement{Strategy: topology.Single, Partitions: 1}
	directory, err := routing.OpenDirectory(ctx, PlacementCatalog{Pool: catalog}, []topology.Assignment{{ModuleID: m.Module, Namespace: m.Namespace, Policy: policy, InitialOwners: []string{"one"}, Initialize: true}}, map[string]routing.PhysicalStore{
		"one": PhysicalRepository{Pool: source, Shard: "one", MaxChangeBytes: 4096},
		"two": PhysicalRepository{Pool: target, Shard: "two", MaxChangeBytes: 4096},
	})
	if err != nil {
		t.Fatal(err)
	}
	repo, err := directory.Lookup(m.Module, m.Namespace, policy)
	if err != nil {
		t.Fatal(err)
	}
	fence := LocalFence{Module: m.Module, Namespace: m.Namespace, Partition: 0, Generation: 1, State: FenceActive}
	key := func(k string) data.Key {
		return data.Key{Namespace: m.Namespace, ScopeType: "item", ScopeID: "a", RecordKey: k}
	}
	value := data.Value{Payload: []byte(`{"n":1}`), PayloadVersion: 1}
	for _, k := range []string{"a", "b", "c"} {
		if _, err := repo.Put(ctx, m.Module, key(k), value, "", 1024, 1024); err != nil {
			t.Fatal(err)
		}
	}
	decisions := MigrationCatalog{Pool: catalog}
	if err := decisions.Create(ctx, m); err != nil {
		t.Fatal(err)
	}
	storage := MigrationStorage{Catalog: decisions, Shards: NewShardPools(map[string]db.Pool{"one": source, "two": target}), MaxChangeBytes: 4096, MaxPageBytes: 8192, PageRows: 1}
	orphan := ModuleDataRepository{Pool: target}
	orphanRecord, e := orphan.Put(ctx, m.Module, key("orphan"), value, "", 1024, 1024)
	if e != nil {
		t.Fatal(e)
	}
	if e = storage.Prepare(ctx, m); !errors.Is(e, topology.ErrMigrationState) {
		t.Fatalf("nonempty target %v", e)
	}
	if e = orphan.Delete(ctx, m.Module, key("orphan"), orphanRecord.Revision); e != nil {
		t.Fatal(e)
	}
	if err := storage.Prepare(ctx, m); err != nil {
		t.Fatal(err)
	}
	if done, err := storage.CopyPage(ctx, m); err != nil || done {
		t.Fatalf("first page %v %v", done, err)
	}
	if _, err := repo.Put(ctx, m.Module, key("0"), value, "", 1024, 1024); err != nil {
		t.Fatal(err)
	}
	// Simulate process loss after source fencing but before the catalog phase
	// acknowledgement. The next step must discover the durable fence.
	for {
		done, err := storage.CopyPage(ctx, m)
		if err != nil {
			t.Fatal(err)
		}
		if done {
			break
		}
	}
	if err := storage.Fence(ctx, m); err != nil {
		t.Fatal(err)
	}
	checkedSwitch := false
	for i := 0; i < 30; i++ {
		worker := coordinator.PartitionMigration{Decisions: decisions, Storage: storage}
		done, err := worker.Step(ctx, m.ID)
		if err != nil {
			t.Fatalf("step %d: %v", i, err)
		}
		state, e := decisions.Load(ctx, m.ID)
		if e != nil {
			t.Fatal(e)
		}
		if state.Phase == topology.Switched && !checkedSwitch {
			checkedSwitch = true
			if _, e = repo.Get(ctx, m.Module, key("a")); !errors.Is(e, topology.ErrStaleMap) {
				t.Fatalf("unactivated target %v", e)
			}
		}
		if done {
			break
		}
		if i == 29 {
			t.Fatal("migration did not finish")
		}
	}
	final, err := decisions.Load(ctx, m.ID)
	if err != nil || final.Phase != topology.Finished {
		t.Fatalf("state %+v %v", final, err)
	}
	placement, err := (PlacementCatalog{Pool: catalog}).Load(ctx, m.Module, m.Namespace)
	if err != nil || placement.Generation != 2 || placement.Owners[0] != "two" {
		t.Fatalf("placement %+v %v", placement, err)
	}
	tf, err := (PartitionFences{Pool: target}).Load(ctx, migrationFence(m, 2, FenceActive))
	if err != nil || tf.State != FenceActive {
		t.Fatalf("target %+v %v", tf, err)
	}
	dst := FencedPartitionRepository{ModuleDataRepository: ModuleDataRepository{Pool: target}, Fence: tf, Policy: policy, Shard: "two", Journal: PartitionJournal{Pool: target, MaxChangeBytes: 4096}}
	for _, k := range []string{"0", "a", "b", "c"} {
		if _, err = dst.Get(ctx, m.Module, key(k)); err != nil {
			t.Fatalf("missing %s %v", k, err)
		}
	}
	if _, err = repo.Get(ctx, m.Module, key("a")); err != nil {
		t.Fatalf("live routing %v", err)
	}
	old := FencedPartitionRepository{ModuleDataRepository: ModuleDataRepository{Pool: source}, Fence: fence, Policy: policy, Shard: "one", Journal: PartitionJournal{Pool: source, MaxChangeBytes: 4096}}
	if _, err = old.Get(ctx, m.Module, key("a")); !errors.Is(err, topology.ErrStaleMap) {
		t.Fatalf("old owner %v", err)
	}
	var count int
	if err = source.QueryRow(ctx, `SELECT count(*) FROM data.records WHERE engine_id=$1 AND namespace=$2`, m.Module, m.Namespace).Scan(&count); err != nil || count != 0 {
		t.Fatalf("cleanup %d %v", count, err)
	}
}
