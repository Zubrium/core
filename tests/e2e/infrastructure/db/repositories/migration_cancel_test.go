//go:build core_test_sources

package repositories

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	coordinator "github.com/Zubrium/core/v3/application/coordination"
	"github.com/Zubrium/core/v3/application/routing"
	"github.com/Zubrium/core/v3/domain/data"
	"github.com/Zubrium/core/v3/domain/topology"
	"github.com/Zubrium/core/v3/infrastructure/db"
	sqliteadapter "github.com/Zubrium/core/v3/infrastructure/db/adapters/sqlite"
)

func TestSQLiteMigrationCancellation(t *testing.T) {
	for _, stage := range []string{"before-prepare", "partial-copy", "source-fenced", "fence-race"} {
		t.Run(stage, func(t *testing.T) {
			ctx := context.Background()
			dir := t.TempDir()
			if err := os.Chmod(dir, 0700); err != nil {
				t.Fatal(err)
			}
			open := func(name string) db.Pool {
				d, err := sqliteadapter.OpenSQLite(ctx, sqliteadapter.SQLiteConfig{Path: filepath.Join(dir, name), MaxConnections: 4, BusyTimeout: time.Second})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = d.Close() })
				return d.RelationalPool()
			}
			catalog, source, target := open("catalog.db"), open("source.db"), open("target.db")
			m := topology.Migration{ID: "first", Module: "test", Namespace: "records", Partition: 0, Generation: 1, Source: "one", Target: "two", Phase: topology.Copying, Automatic: true}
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
			key := func(k string) data.Key {
				return data.Key{Namespace: m.Namespace, ScopeType: "item", ScopeID: "a", RecordKey: k}
			}
			value := data.Value{Payload: []byte(`{"n":1}`), PayloadVersion: 1}
			for _, k := range []string{"a", "b", "c"} {
				if _, err = repo.Put(ctx, m.Module, key(k), value, "", 1024, 1024); err != nil {
					t.Fatal(err)
				}
			}
			decisions := MigrationCatalog{Pool: catalog}
			if err = decisions.Create(ctx, m); err != nil {
				t.Fatal(err)
			}
			storage := MigrationStorage{Catalog: decisions, Shards: NewShardPools(map[string]db.Pool{"one": source, "two": target}), MaxChangeBytes: 4096, MaxPageBytes: 8192, PageRows: 1}
			if stage != "before-prepare" {
				if err = storage.Prepare(ctx, m); err != nil {
					t.Fatal(err)
				}
				if _, err = repo.Put(ctx, m.Module, key("a"), value, "", 1024, 1024); err == nil {
					t.Fatal("duplicate create unexpectedly accepted")
				}
				record, e := repo.Get(ctx, m.Module, key("a"))
				if e != nil {
					t.Fatal(e)
				}
				if _, e = repo.Put(ctx, m.Module, key("a"), value, record.Revision, 1024, 1024); e != nil {
					t.Fatalf("journal write: %v", e)
				}
				if _, err = storage.CopyPage(ctx, m); err != nil {
					t.Fatal(err)
				}
			}
			if stage == "source-fenced" || stage == "fence-race" {
				for {
					done, e := storage.CopyPage(ctx, m)
					if e != nil {
						t.Fatal(e)
					}
					if done {
						break
					}
				}
				if stage == "source-fenced" {
					if err = storage.Fence(ctx, m); err != nil {
						t.Fatal(err)
					}
				}
			}
			worker := coordinator.PartitionMigration{Decisions: decisions, Storage: storage}
			if stage == "before-prepare" {
				worker.ShouldCancel = func(context.Context, topology.Migration) (bool, error) { return true, nil }
				if _, err = worker.Step(ctx, m.ID); err != nil {
					t.Fatal(err)
				}
			} else if err = decisions.Advance(ctx, m.ID, topology.Copying, topology.Cancelling); err != nil {
				t.Fatal(err)
			}
			wasFenced := stage == "source-fenced"
			if stage == "fence-race" {
				cancelling, e := decisions.Load(ctx, m.ID)
				if e != nil {
					t.Fatal(e)
				}
				start := make(chan struct{})
				results := make(chan error, 2)
				go func() { <-start; results <- storage.Fence(ctx, m) }()
				go func() { <-start; _, _, e := storage.CancelPage(ctx, cancelling); results <- e }()
				close(start)
				<-results
				<-results // either CAS may lose
				f, e := (PartitionFences{Pool: source}).Load(ctx, migrationFence(m, m.Generation, FenceActive))
				if e != nil {
					t.Fatal(e)
				}
				wasFenced = f.State == FenceFenced
			}
			for i := 0; i < 30; i++ {
				done, e := worker.Step(ctx, m.ID)
				if e != nil {
					t.Fatal(e)
				}
				if done {
					break
				}
				state, e := decisions.Load(ctx, m.ID)
				if e != nil {
					t.Fatal(e)
				}
				if wasFenced && state.Phase == topology.Fenced {
					break
				}
				if i == 29 {
					t.Fatal("cancellation did not finish")
				}
			}
			state, err := decisions.Load(ctx, m.ID)
			if err != nil {
				t.Fatal(err)
			}
			if wasFenced {
				if state.Phase != topology.Fenced {
					t.Fatalf("phase %s", state.Phase)
				}
				for i := 0; i < 30; i++ {
					done, e := worker.Step(ctx, m.ID)
					if e != nil {
						t.Fatal(e)
					}
					if done {
						break
					}
				}
				state, err = decisions.Load(ctx, m.ID)
				if err != nil || state.Phase != topology.Finished {
					t.Fatalf("finish %s %v", state.Phase, err)
				}
				return
			}
			if state.Phase != topology.Cancelled {
				t.Fatalf("phase %s", state.Phase)
			}
			if err = storage.Prepare(ctx, m); err == nil {
				t.Fatal("stale prepare accepted")
			}
			var count int
			if err = target.QueryRow(ctx, `SELECT count(*) FROM data.records WHERE engine_id=$1 AND namespace=$2`, m.Module, m.Namespace).Scan(&count); err != nil || count != 0 {
				t.Fatalf("target count %d %v", count, err)
			}
			for _, k := range []string{"a", "b", "c"} {
				if _, err = repo.Get(ctx, m.Module, key(k)); err != nil {
					t.Fatal(err)
				}
			}
			// A later proposal can reuse the same placement generation after cancellation.
			next := m
			next.ID = "second"
			next.Automatic = false
			if err = decisions.Create(ctx, next); err != nil {
				t.Fatal(err)
			}
			if err = storage.Prepare(ctx, next); err != nil {
				t.Fatal(err)
			}
			if _, err = storage.CopyPage(ctx, m); !errors.Is(err, topology.ErrStaleMap) && err == nil {
				t.Fatal("stale copy accepted")
			}
			nextWorker := coordinator.PartitionMigration{Decisions: decisions, Storage: storage}
			for i := 0; i < 40; i++ {
				done, e := nextWorker.Step(ctx, next.ID)
				if e != nil {
					t.Fatal(e)
				}
				if done {
					break
				}
				if i == 39 {
					t.Fatal("replanned migration did not finish")
				}
			}
		})
	}
}
