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
