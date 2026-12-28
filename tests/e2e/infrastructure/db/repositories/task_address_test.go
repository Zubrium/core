//go:build core_test_sources

package repositories

import (
	"context"
	"errors"
	sqldb "github.com/Zubrium/core/v3/infrastructure/db"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	app "github.com/Zubrium/core/v3/application/coordination"
	coord "github.com/Zubrium/core/v3/domain/coordination"
	sqlite "github.com/Zubrium/core/v3/infrastructure/db/adapters/sqlite"
	"github.com/google/uuid"
)

func TestSQLiteCommittedChildAddresses(t *testing.T) {
	ctx := t.Context()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	root := t.TempDir()
	check(os.Chmod(root, 0700))
	path := filepath.Join(root, "address.db")
	t.Logf("temporary SQLite %s", path)
	db, err := sqlite.OpenSQLite(ctx, sqlite.SQLiteConfig{Path: path, MaxConnections: 4, BusyTimeout: 2 * time.Second})
	check(err)
	defer db.Close()
	pool := db.RelationalPool()
	store := CoordinatorStore{Pool: pool}
	owner := uuid.New()
	epoch, err := RegisterCoordinatorInstance(ctx, pool, owner, strings.Repeat("a", 64), time.Minute, time.Hour)
	check(err)
	cfg := app.WorkflowClientConfig{Admission: coord.AdmissionPolicy{Freshness: coord.FreshnessPolicy{Mode: coord.KeepUntilComplete}, Mode: coord.AllowQueued, MaxPending: 100}, Store: store, TaskClass: "engine.website", TaskClasses: []string{"engine.website", "worker.one", "engine.other"}, InstanceID: owner, ConfigEpoch: epoch, MaxAttempts: 3, Retention: time.Hour}
	c, err := app.NewWorkflowClient(cfg)
	check(err)
	receipt, err := c.Start(ctx, app.WorkflowStartRequest{OperationID: "build-page", ContractVersion: 1, IdempotencyKey: "addressing", Payload: []byte("{}")})
	check(err)
	workflow := receipt.WorkflowID
	task, err := claimWorkflowRoot(ctx, pool, owner, epoch)
	check(err)
	child := func(key string) coord.TaskChild {
		return coord.TaskChild{Kind: coord.TaskKindOperation, Operation: &coord.OperationRef{ClassID: "worker.one", ID: "render-page", Version: 1}, EmissionKey: key, Payload: []byte("{}"), MaxAttempts: 2}
	}
	complete := func(task Task, children ...coord.TaskChild) error {
		return store.Complete(ctx, task.ID, owner, epoch, task.FencingToken, 32, 8, time.Hour, coord.TaskOutcome{Result: []byte("{}"), Children: children})
	}
	if err = complete(task, child("left"), child("left")); err == nil {
		t.Fatal("duplicate emissions")
	}
	if ids, e := c.ChildTaskIDs(ctx, workflow, task.ID); !errors.Is(e, coord.ErrTaskMissing) || ids != nil {
		t.Fatalf("uncommitted ids %v %v", ids, e)
	}
	check(complete(task, child("left"), child("right")))
	ids, err := c.ChildTaskIDs(ctx, workflow, task.ID)
	check(err)
	if len(ids) != 2 || ids["left"] == ids["right"] {
		t.Fatal(ids)
	}
	branches, err := store.Claim(ctx, owner, epoch, []string{"worker.one"}, 2, time.Minute, time.Hour)
	check(err)
	if len(branches) != 2 {
		t.Fatal(len(branches))
	}
	leaves := map[uuid.UUID]uuid.UUID{}
	for _, branch := range branches {
		if branch.ParentTaskID != task.ID || branch.ID != ids[branch.EmissionKey] {
			t.Fatal("wrong parent or child")
		}
		check(complete(branch, child("shared")))
		leaf, e := c.ResolveTaskID(ctx, workflow, branch.ID, "shared")
		check(e)
		if leaf == uuid.Nil {
			t.Fatal("nil child")
		}
		leaves[branch.ID] = leaf
	}
	if leaves[ids["left"]] == leaves[ids["right"]] {
		t.Fatal("crossed branches")
	}
	foreignCfg := cfg
	foreignCfg.TaskClass = "engine.other"
	foreign, err := app.NewWorkflowClient(foreignCfg)
	check(err)
	if _, e := foreign.ResolveTaskID(ctx, workflow, task.ID, "left"); !errors.Is(e, coord.ErrTaskMissing) {
		t.Fatalf("foreign task: %v", e)
	}
	if _, e := c.ResolveTaskID(ctx, workflow, task.ID, "shared"); !errors.Is(e, coord.ErrTaskMissing) {
		t.Fatalf("foreign branch: %v", e)
	}
	for parent, id := range leaves {
		got, e := c.ResolveTaskID(ctx, workflow, parent, "shared")
		check(e)
		if got != id {
			t.Fatal("receipt lost")
		}
	}
	if os.Getenv("CORE_TASK_ADDRESS_SCALE") == "1" {
		verifyAddressScale(t, pool, cfg, workflow, task.ID, ids["left"])
	}
	check(ReleaseCoordinatorInstance(ctx, pool, owner, epoch))
	if id, e := c.ResolveTaskID(ctx, workflow, task.ID, "left"); e == nil || id != uuid.Nil {
		t.Fatal("expired owner")
	}
}

type addressProbe struct {
	sqldb.Pool
	calls int
}

func (p *addressProbe) QueryRow(ctx context.Context, query string, args ...any) sqldb.Row {
	p.calls++
	return p.Pool.QueryRow(ctx, query, args...)
}

func verifyAddressScale(t *testing.T, pool sqldb.Pool, cfg app.WorkflowClientConfig, workflow, parent, expected uuid.UUID) {
	t.Helper()
	ctx := t.Context()
	probe := &addressProbe{Pool: pool}
	cfg.Store = CoordinatorStore{Pool: probe}
	client, err := app.NewWorkflowClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	// The fixture starts with a root, two branches and two leaves. Add a
	// synthetic tree with bounded fan-out so we exercise real SQLite indexes.
	previous := 5
	for _, size := range []int{100, 1000, 10000, 100000} {
		_, err = pool.Exec(ctx, `WITH RECURSIVE seq(n) AS (SELECT $1 UNION ALL SELECT n+1 FROM seq WHERE n<$2)
 INSERT INTO coordination.tasks(task_id,workflow_id,task_kind,task_class_id,operation_id,contract_version,parent_task_id,emission_key,payload,state,max_attempts,config_epoch)
 SELECT printf('00000000-0000-4000-8000-%012d',n),$3,'operation','worker.one','render-page',1,
 CASE WHEN n/64<6 THEN $4 ELSE printf('00000000-0000-4000-8000-%012d',n/64) END,'extra-'||n,'{}','succeeded',2,$5 FROM seq`, previous+1, size, workflow, parent, cfg.ConfigEpoch)
		if err != nil {
			t.Fatal(err)
		}
		previous = size
		var count int
		if err = pool.QueryRow(ctx, `SELECT count(*) FROM coordination.tasks WHERE workflow_id=$1`, workflow).Scan(&count); err != nil || count != size {
			t.Fatalf("size=%d err=%v", count, err)
		}
		rows, err := pool.Query(ctx, "EXPLAIN QUERY PLAN "+resolveChildSQL, cfg.TaskClass, cfg.ConfigEpoch, cfg.InstanceID, workflow, parent, "left")
		if err != nil {
			t.Fatal(err)
		}
		var path string
		for rows.Next() {
			var a, b, c int
			var d string
			if err = rows.Scan(&a, &b, &c, &d); err != nil {
				rows.Close()
				t.Fatal(err)
			}
			if strings.Contains(d, "tasks_emission_idempotency_idx") {
				path = d
			}
		}
		if e := rows.Err(); e != nil {
			t.Fatal(e)
		}
		rows.Close()
		if path == "" {
			t.Fatal("missing composite index")
		}
		probe.calls = 0
		got, err := client.ResolveTaskID(ctx, workflow, parent, "left")
		if err != nil || got != expected || probe.calls != 1 {
			t.Fatalf("lookup=%s err=%v queries=%d", got, err, probe.calls)
		}
		t.Logf("tasks=%d queries=%d plan=%s", size, probe.calls, path)
	}
}
