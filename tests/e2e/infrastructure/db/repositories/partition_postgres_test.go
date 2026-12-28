//go:build core_test_sources

package repositories

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	coordinator "github.com/Zubrium/core/v3/application/coordination"
	"github.com/Zubrium/core/v3/domain/data"
	"github.com/Zubrium/core/v3/domain/topology"
	"github.com/Zubrium/core/v3/infrastructure/db"
	pgadapter "github.com/Zubrium/core/v3/infrastructure/db/adapters/postgres"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestPostgresPartitionImageRestrictedRuntime(t *testing.T) {
	url := os.Getenv("TEST_PARTITION_RUNTIME_POSTGRES_URL")
	if url == "" {
		t.Skip("requires a disposable PostgreSQL runtime role")
	}
	ctx := context.Background()
	pg, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer pg.Close()
	pool := pgadapter.WrapPostgreSQL(pg)
	var canUpdate bool
	if err = pool.QueryRow(ctx, `SELECT has_sequence_privilege(current_user,'data.revision_seq','UPDATE')`).Scan(&canUpdate); err != nil || canUpdate {
		t.Fatalf("runtime permissions %v %v", canUpdate, err)
	}
	testPartitionImageOnPool(t, pool)
}

func testPartitionImageOnPool(t *testing.T, pool db.Pool) {
	t.Helper()
	ctx := context.Background()
	var err error
	m := topology.Migration{ID: "pg_move", Module: "test", Namespace: "records", Partition: 0, Generation: 1, Source: "one", Target: "two", Phase: topology.Copying}
	f := LocalFence{Module: m.Module, Namespace: m.Namespace, Partition: 0, Generation: 2, State: FenceStandby, MigrationID: m.ID}
	fences := PartitionFences{Pool: pool}
	if err = fences.Provision(ctx, f); err != nil {
		t.Fatal(err)
	}
	journal := PartitionJournal{Pool: pool, MaxChangeBytes: 4096}
	if err = journal.Open(ctx, m); err != nil {
		t.Fatal(err)
	}
	policy := topology.Placement{Strategy: topology.Single, Partitions: 1}
	key := data.Key{Namespace: "records", ScopeType: "item", ScopeID: "a", RecordKey: "one"}
	keyJSON, _ := json.Marshal(key)
	rev, _ := data.PersistentRevision(1000000)
	now := time.Now().UTC().Truncate(time.Microsecond)
	image := data.Record{Payload: []byte(`{"n":1}`), PayloadVersion: 1, IndexData: []byte(`{}`), Revision: rev, CreatedAt: now, UpdatedAt: now}
	raw, err := json.Marshal(image)
	if err != nil {
		t.Fatal(err)
	}
	applier := PartitionImageApplier{Migration: m, Policy: policy, Shard: "two"}
	if ok, e := CopyJournalPage(ctx, journal, m, applier, "", CopyPage{Complete: true}, 4096); e != nil || !ok {
		t.Fatalf("copy completion %v %v", ok, e)
	}
	replay := ReplayJournal{Journal: journal, Migration: m, ApplyChange: applier.Apply}
	if n, err := coordinator.Replay(ctx, replay, m.ID, []topology.Change{{Sequence: 1, Key: string(keyJSON), Record: raw}}); err != nil || n != 1 {
		t.Fatalf("replay %d %v", n, err)
	}
	if err = fences.Transition(ctx, f, FenceActive, m.ID); err != nil {
		t.Fatal(err)
	}
	active, err := fences.Load(ctx, f)
	if err != nil {
		t.Fatal(err)
	}
	repo := FencedPartitionRepository{ModuleDataRepository: ModuleDataRepository{Pool: pool}, Fence: active, Policy: policy, Shard: "two", Journal: journal}
	stored, err := repo.Get(ctx, "test", key)
	if err != nil || stored.Revision != rev {
		t.Fatalf("read %+v %v", stored, err)
	}
	updated, err := repo.Put(ctx, "test", key, data.Value{Payload: []byte(`{"n":2}`), PayloadVersion: 1}, rev, 1024, 1024)
	if err != nil {
		t.Fatal(err)
	}
	n, _ := updated.Revision.Persistent()
	if n <= 1000000 {
		t.Fatalf("revision reused: %d", n)
	}
}

func TestPostgresPartitionMigrationWorkflow(t *testing.T) {
	urls := []string{os.Getenv("TEST_PARTITION_PG_CATALOG_URL"), os.Getenv("TEST_PARTITION_PG_SOURCE_URL"), os.Getenv("TEST_PARTITION_PG_TARGET_URL")}
	for _, url := range urls {
		if url == "" {
			t.Skip("requires three disposable PostgreSQL databases")
		}
	}
	var pools []db.Pool
	for _, url := range urls {
		pg, err := pgxpool.New(context.Background(), url)
		if err != nil {
			t.Fatal(err)
		}
		defer pg.Close()
		pools = append(pools, pgadapter.WrapPostgreSQL(pg))
	}
	testPartitionMigrationWorkflow(t, pools[0], pools[1], pools[2])
}
