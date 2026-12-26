//go:build core_test_sources

package repositories

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	sqldb "github.com/Zubrium/core/v2/infrastructure/db"
	mariaadapter "github.com/Zubrium/core/v2/infrastructure/db/adapters/mariadb"
	pgadapter "github.com/Zubrium/core/v2/infrastructure/db/adapters/postgres"
	sqliteadapter "github.com/Zubrium/core/v2/infrastructure/db/adapters/sqlite"

	// The same lease and recovery contract runs against each actual database.

	coord "github.com/Zubrium/core/v2/domain/coordination"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestCoordinatorBackendContract(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres", "mariadb"} {
		t.Run(backend, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
			defer cancel()
			var open func(bool) (sqldb.Pool, error)
			switch backend {
			case "sqlite":
				dir := t.TempDir()
				if err := os.Chmod(dir, 0700); err != nil {
					t.Fatal(err)
				}
				open = func(_ bool) (sqldb.Pool, error) {
					d, err := sqliteadapter.OpenSQLite(ctx, sqliteadapter.SQLiteConfig{Path: filepath.Join(dir, "core.db"), MaxConnections: 8, BusyTimeout: 5 * time.Second})
					if err != nil {
						return nil, err
					}
					return d.RelationalPool(), nil
				}
			case "postgres", "mariadb":
				url := os.Getenv("TEST_COORDINATOR_MATRIX_" + strings.ToUpper(backend) + "_URL")
				if url == "" {
					t.Skip("dedicated disposable database not configured")
				}
				if !strings.Contains(url, "/zubrium_core_qa_") || !strings.Contains(url, "_coordinator_matrix") {
					t.Fatal("refusing non-disposable database")
				}
				atlas := os.Getenv("TEST_ATLAS_BINARY")
				if atlas == "" {
					t.Fatal("Atlas binary required")
				}
				open = func(migrate bool) (sqldb.Pool, error) {
					if backend == "postgres" {
						p, err := pgxpool.New(ctx, url)
						if err != nil {
							return nil, err
						}
						if migrate {
							if err := pgadapter.Migrate(ctx, p, atlas, 20*time.Second); err != nil {
								p.Close()
								return nil, err
							}
						}
						return pgadapter.WrapPostgreSQL(p), nil
					}
					d, err := mariaadapter.OpenMariaDB(ctx, mariaadapter.MariaDBConfig{URL: url, MaxConnections: 8, ConnectTimeout: 5 * time.Second, MaxLifetime: time.Minute, MaxIdleTime: time.Minute})
					if err != nil {
						return nil, err
					}
					if migrate {
						if err := mariaadapter.MigrateMariaDB(ctx, d, url, atlas, 20*time.Second); err != nil {
							_ = d.Close()
							return nil, err
						}
					}
					return d, nil
				}
			}
			pool, err := open(true)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if pool != nil {
					_ = pool.Close()
				}
			}()
			owner, epoch := registerWorkflowTestInstance(t, ctx, pool)
			request := workflowTestRequest(owner, epoch, "engine.example", "process", `{"input":"matrix"}`)
			workflow, created, err := StartCoordinatorWorkflow(ctx, pool, request)
			if err != nil || !created {
				t.Fatalf("start: %v", err)
			}
			replay, created, err := StartCoordinatorWorkflow(ctx, pool, request)
			if err != nil || created || replay.ID != workflow.ID {
				t.Fatalf("replay: %v", err)
			}
			var wg sync.WaitGroup
			results := make(chan []Task, 8)
			errs := make(chan error, 8)
			for i := 0; i < 8; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					tasks, err := ClaimTasks(ctx, pool, owner, epoch, []string{"engine.example"}, 1, time.Second, time.Hour)
					results <- tasks
					errs <- err
				}()
			}
			wg.Wait()
			close(results)
			close(errs)
			for err := range errs {
				if err != nil {
					t.Fatalf("claim: %v", err)
				}
			}
			var claimed []Task
			for tasks := range results {
				claimed = append(claimed, tasks...)
			}
			if len(claimed) != 1 || claimed[0].FencingToken != 1 {
				t.Fatalf("claims: %+v", claimed)
			}
			second := uuid.New()
			secondEpoch, err := RegisterCoordinatorInstance(ctx, pool, second, strings.Repeat("a", 64), time.Minute, time.Hour)
			if err != nil || secondEpoch != epoch {
				t.Fatalf("register replacement: %v", err)
			}
			select {
			case <-time.After(1200 * time.Millisecond):
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			tasks, err := ClaimTasks(ctx, pool, second, epoch, []string{"engine.example"}, 1, time.Minute, time.Hour)
			if err != nil || len(tasks) != 1 || tasks[0].ID != claimed[0].ID || tasks[0].FencingToken <= claimed[0].FencingToken {
				t.Fatalf("takeover: %v %+v", err, tasks)
			}
			root := tasks[0]
			outcome := coord.TaskOutcome{Result: json.RawMessage(`{"done":true}`), Children: []coord.TaskChild{{Kind: coord.TaskKindOperation, Operation: &coord.OperationRef{ClassID: "worker.example", ID: "transform", Version: 1}, EmissionKey: "child", Payload: json.RawMessage(`{}`), MaxAttempts: 2}}}
			if err := CompleteCoordinatorTask(ctx, pool, root.ID, owner, epoch, claimed[0].FencingToken, 10, 4, time.Hour, outcome); !errors.Is(err, ErrTaskNotOwned) {
				t.Fatalf("stale completion: %v", err)
			}
			invalid := coord.TaskOutcome{Result: outcome.Result, Children: append([]coord.TaskChild(nil), outcome.Children...)}
			invalid.Children[0].DependsOnEmissions = []string{"missing"}
			if err := CompleteCoordinatorTask(ctx, pool, root.ID, second, epoch, root.FencingToken, 10, 4, time.Hour, invalid); !errors.Is(err, ErrCoordinatorInvalid) {
				t.Fatalf("invalid child dependency: %v", err)
			}
			before, err := GetCoordinatorWorkflowDetail(ctx, pool, second, epoch, workflow.ID, 10, nil)
			if err != nil || len(before.TaskPage.Items) != 1 || before.TaskPage.Items[0].State != "running" {
				t.Fatalf("partial completion after rollback: %v %+v", err, before.TaskPage)
			}
			if err := CompleteCoordinatorTask(ctx, pool, root.ID, second, epoch, root.FencingToken, 10, 4, time.Hour, outcome); err != nil {
				t.Fatalf("complete and emit: %v", err)
			}
			if err := CompleteCoordinatorTask(ctx, pool, root.ID, second, epoch, root.FencingToken, 10, 4, time.Hour, outcome); !errors.Is(err, ErrTaskNotOwned) {
				t.Fatalf("lost acknowledgement replay: %v", err)
			}
			detail, err := GetCoordinatorWorkflowDetail(ctx, pool, second, epoch, workflow.ID, 10, nil)
			if err != nil || len(detail.TaskPage.Items) != 2 {
				t.Fatalf("workflow detail: %v %+v", err, detail.TaskPage)
			}
			for _, task := range detail.TaskPage.Items {
				if task.ID != root.ID && (len(task.DependsOn) != 1 || task.DependsOn[0] != root.ID) {
					t.Fatalf("child dependencies: %+v", task.DependsOn)
				}
			}
			if err := pool.Close(); err != nil {
				t.Fatal(err)
			}
			pool = nil
			pool, err = open(false)
			if err != nil {
				t.Fatal(err)
			}
			children, err := ClaimTasks(ctx, pool, second, epoch, []string{"worker.example"}, 2, time.Minute, time.Hour)
			if err != nil || len(children) != 1 {
				t.Fatalf("recovered child: %v %+v", err, children)
			}
			child := children[0]
			if err := CompleteCoordinatorTask(ctx, pool, child.ID, second, epoch, child.FencingToken, 10, 4, time.Hour, coord.TaskOutcome{Result: json.RawMessage(`{}`)}); err != nil {
				t.Fatal(err)
			}
			got, err := GetCoordinatorWorkflow(ctx, pool, "engine.example", second, epoch, workflow.ID)
			if err != nil || got.State != "succeeded" {
				t.Fatalf("recovered workflow: %v %s", err, got.State)
			}
		})
	}
}
