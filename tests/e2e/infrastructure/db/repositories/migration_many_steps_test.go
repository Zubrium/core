//go:build core_test_sources

package repositories

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	coordinator "github.com/Zubrium/core/v3/application/coordination"
	"github.com/Zubrium/core/v3/application/routing"
	corecoord "github.com/Zubrium/core/v3/domain/coordination"
	"github.com/Zubrium/core/v3/domain/data"
	"github.com/Zubrium/core/v3/domain/topology"
	"github.com/Zubrium/core/v3/infrastructure/db"
	sqlite "github.com/Zubrium/core/v3/infrastructure/db/adapters/sqlite"
	"github.com/google/uuid"
)

func TestSQLiteMigrationContinuesBeyondWorkflowTaskLimit(t *testing.T) {
	root := t.TempDir()
	if err := os.Chmod(root, 0700); err != nil {
		t.Fatal(err)
	}
	open := func() map[string]db.Pool {
		pools := map[string]db.Pool{}
		for _, name := range []string{"catalog", "one", "two"} {
			path := filepath.Join(root, name+".db")
			t.Logf("disposable SQLite %s", path)
			d, err := sqlite.OpenSQLite(t.Context(), sqlite.SQLiteConfig{Path: path, MaxConnections: 4, BusyTimeout: time.Second})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = d.Close() })
			pools[name] = d.RelationalPool()
		}
		return pools
	}
	testMigrationContinuesBeyondWorkflowTaskLimit(t, open(), open)
}

func testMigrationContinuesBeyondWorkflowTaskLimit(t *testing.T, pools map[string]db.Pool, reopen func() map[string]db.Pool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	const module, namespace = "engine.migration", "records"
	policy := topology.Placement{Strategy: topology.Single, Partitions: 1}
	directory, err := routing.OpenDirectory(ctx, PlacementCatalog{Pool: pools["catalog"]}, []topology.Assignment{{ModuleID: module, Namespace: namespace, Policy: policy, InitialOwners: []string{"one"}, Initialize: true}}, map[string]routing.PhysicalStore{
		"one": PhysicalRepository{Pool: pools["one"], Shard: "one", MaxChangeBytes: 4096},
		"two": PhysicalRepository{Pool: pools["two"], Shard: "two", MaxChangeBytes: 4096},
	})
	if err != nil {
		t.Fatal(err)
	}
	repo, err := directory.Lookup(module, namespace, policy)
	if err != nil {
		t.Fatal(err)
	}
	revisions := map[data.Key]data.Revision{}
	for i := 0; i < 8; i++ {
		key := data.Key{Namespace: namespace, ScopeType: "global", ScopeID: "all", RecordKey: fmt.Sprintf("%03d", i)}
		record, e := repo.Put(ctx, module, key, data.Value{Payload: []byte(`{"n":1}`), PayloadVersion: 1}, "", 1024, 1024)
		if e != nil {
			t.Fatal(e)
		}
		revisions[key] = record.Revision
	}
	migration := topology.Migration{ID: "many_steps", Module: module, Namespace: namespace, Partition: 0, Generation: 1, Source: "one", Target: "two", Phase: topology.Copying}
	payload, err := json.Marshal(migration)
	if err != nil {
		t.Fatal(err)
	}
	owner := uuid.New()
	epoch, err := RegisterCoordinatorInstance(ctx, pools["catalog"], owner, fmt.Sprintf("%064x", 21), time.Minute, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	var previousOwner uuid.UUID
	var previousEpoch int64
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if previousOwner != uuid.Nil {
			_ = ReleaseCoordinatorInstance(cleanup, pools["catalog"], previousOwner, previousEpoch)
		}
		_ = ReleaseCoordinatorInstance(cleanup, pools["catalog"], owner, epoch)
	}()
	workflow, rootTask := uuid.New(), uuid.New()
	hash := corecoord.WorkflowFreshnessHash(corecoord.PartitionOperation, 1, payload, time.Time{}, "", 0)
	request := corecoord.WorkflowRequest{Partition: &corecoord.PartitionAdmission{Actor: "qa", Attached: true}, ID: workflow, Owner: owner, OwnerClassID: corecoord.PartitionTaskClass, IdempotencyKey: "many-steps", InputHash: hash[:], ConfigEpoch: epoch, Retention: time.Hour,
		Admission: corecoord.AdmissionPolicy{Mode: corecoord.AllowQueued, MaxPending: 100, Freshness: corecoord.FreshnessPolicy{Mode: corecoord.KeepUntilComplete}},
		Root:      corecoord.TaskRequest{ID: rootTask, Kind: corecoord.TaskKindOperation, Operation: &corecoord.OperationRef{ClassID: corecoord.PartitionTaskClass, ID: corecoord.PartitionOperation, Version: 1}, Payload: payload, MaxAttempts: 3}}
	if _, _, err = StartCoordinatorWorkflow(ctx, pools["catalog"], request); err != nil {
		t.Fatal(err)
	}
	decisions := MigrationCatalog{Pool: pools["catalog"]}
	storage := MigrationStorage{Catalog: decisions, Shards: NewShardPools(pools), MaxChangeBytes: 4096, MaxPageBytes: 8192, PageRows: 1}
	executor := coordinator.PartitionExecutor{Workflow: coordinator.PartitionMigration{Decisions: decisions, Storage: storage}, Registrar: decisions, StepsPerTask: 1, MaxAttempts: 3}
	done := false
	for step := 0; step < 100; step++ {
		tasks, e := ClaimTasks(ctx, pools["catalog"], owner, epoch, []string{corecoord.PartitionTaskClass}, 1, time.Minute, time.Hour)
		if e != nil || len(tasks) != 1 {
			t.Fatalf("claim step %d: tasks=%v error=%v", step, tasks, e)
		}
		if tasks[0].ID != rootTask {
			t.Fatalf("continuation created task %v", tasks[0].ID)
		}
		outcome, e := executor.Execute(ctx, tasks[0])
		if e != nil {
			t.Fatalf("execute step %d: %v", step, e)
		}
		if step == 0 {
			if !outcome.Continue {
				t.Fatal("first step did not request continuation")
			}
			invalid := outcome
			invalid.Result = []byte(`{}`)
			if e = CompleteCoordinatorTask(ctx, pools["catalog"], tasks[0].ID, owner, epoch, tasks[0].FencingToken, 2, 1, time.Hour, invalid); !errors.Is(e, ErrCoordinatorInvalid) {
				t.Fatalf("result accepted with continuation: %v", e)
			}
		}
		if step == 1 {
			if _, e = pools["catalog"].Exec(ctx, `UPDATE coordination.tasks SET lease_until=clock_timestamp() WHERE task_id=$1`, tasks[0].ID); e != nil {
				t.Fatal(e)
			}
			if e = CompleteCoordinatorTask(ctx, pools["catalog"], tasks[0].ID, owner, epoch, tasks[0].FencingToken, 2, 1, time.Hour, outcome); !errors.Is(e, ErrTaskNotOwned) {
				t.Fatalf("expired lease accepted: %v", e)
			}
			continue
		}
		e = CompleteCoordinatorTask(ctx, pools["catalog"], tasks[0].ID, owner, epoch, tasks[0].FencingToken, 2, 1, time.Hour, outcome)
		if e != nil {
			t.Fatalf("complete step %d with limit 2: %v", step, e)
		}
		if step == 0 {
			e = CompleteCoordinatorTask(ctx, pools["catalog"], tasks[0].ID, owner, epoch, tasks[0].FencingToken, 2, 1, time.Hour, outcome)
			if !errors.Is(e, ErrTaskNotOwned) {
				t.Fatalf("lost acknowledgement replay: %v", e)
			}
			// Simulate process loss after a committed checkpoint by closing all
			// pools, opening the same databases and registering a new instance.
			previousOwner, previousEpoch = owner, epoch
			for name, pool := range pools {
				if e = pool.Close(); e != nil {
					t.Fatalf("close %s: %v", name, e)
				}
			}
			pools = reopen()
			owner = uuid.New()
			epoch, e = RegisterCoordinatorInstance(ctx, pools["catalog"], owner, fmt.Sprintf("%064x", 21), time.Minute, time.Hour)
			if e != nil {
				t.Fatal(e)
			}
			request.Owner, request.ConfigEpoch = owner, epoch
			replayed, created, e := StartCoordinatorWorkflow(ctx, pools["catalog"], request)
			if e != nil || created || replayed.ID != workflow {
				t.Fatalf("restart replay: %+v created=%v error=%v", replayed, created, e)
			}
			directory, e = routing.OpenDirectory(ctx, PlacementCatalog{Pool: pools["catalog"]}, []topology.Assignment{{ModuleID: module, Namespace: namespace, Policy: policy}}, map[string]routing.PhysicalStore{
				"one": PhysicalRepository{Pool: pools["one"], Shard: "one", MaxChangeBytes: 4096},
				"two": PhysicalRepository{Pool: pools["two"], Shard: "two", MaxChangeBytes: 4096},
			})
			if e != nil {
				t.Fatal(e)
			}
			repo, e = directory.Lookup(module, namespace, policy)
			if e != nil {
				t.Fatal(e)
			}
			decisions = MigrationCatalog{Pool: pools["catalog"]}
			storage = MigrationStorage{Catalog: decisions, Shards: NewShardPools(pools), MaxChangeBytes: 4096, MaxPageBytes: 8192, PageRows: 1}
			executor = coordinator.PartitionExecutor{Workflow: coordinator.PartitionMigration{Decisions: decisions, Storage: storage}, Registrar: decisions, StepsPerTask: 1, MaxAttempts: 3}
		}
		status, e := GetCoordinatorWorkflowStatus(ctx, pools["catalog"], corecoord.PartitionTaskClass, owner, epoch, workflow)
		if e != nil {
			t.Fatal(e)
		}
		if status.State == "succeeded" {
			done = true
			break
		}
	}
	if !done {
		t.Fatal("migration exceeded bounded test steps")
	}
	var count int
	if err = pools["catalog"].QueryRow(ctx, `SELECT count(*) FROM coordination.tasks WHERE workflow_id=$1`, workflow).Scan(&count); err != nil || count != 1 {
		t.Fatalf("task count=%d error=%v", count, err)
	}
	for key, revision := range revisions {
		record, e := repo.Get(ctx, module, key)
		if e != nil || record.Revision != revision {
			t.Fatalf("record %s revision=%v error=%v", key.RecordKey, record.Revision, e)
		}
	}
	// Non-system operations cannot request the reserved continuation. The
	// rejection leaves the lease usable for an ordinary completion.
	other, task := uuid.New(), uuid.New()
	op := &corecoord.OperationRef{ClassID: "engine.other", ID: "test.operation", Version: 1}
	body := []byte(`{}`)
	digest := corecoord.WorkflowFreshnessHash(op.ID, op.Version, body, time.Time{}, "", 0)
	otherRequest := corecoord.WorkflowRequest{ID: other, Owner: owner, OwnerClassID: op.ClassID, IdempotencyKey: "other-workflow", InputHash: digest[:], ConfigEpoch: epoch, Retention: time.Hour, Admission: request.Admission,
		Root: corecoord.TaskRequest{ID: task, Kind: corecoord.TaskKindOperation, Operation: op, Payload: body, MaxAttempts: 1}}
	if _, _, err = StartCoordinatorWorkflow(ctx, pools["catalog"], otherRequest); err != nil {
		t.Fatal(err)
	}
	claims, e := ClaimTasks(ctx, pools["catalog"], owner, epoch, []string{op.ClassID}, 1, time.Minute, time.Hour)
	if e != nil || len(claims) != 1 {
		t.Fatalf("other claim %v %v", claims, e)
	}
	if e = CompleteCoordinatorTask(ctx, pools["catalog"], task, owner, epoch, claims[0].FencingToken, 2, 1, time.Hour, corecoord.TaskOutcome{Continue: true}); !errors.Is(e, ErrCoordinatorInvalid) {
		t.Fatalf("non-system continuation: %v", e)
	}
	if e = CompleteCoordinatorTask(ctx, pools["catalog"], task, owner, epoch, claims[0].FencingToken, 2, 1, time.Hour, corecoord.TaskOutcome{Result: body}); e != nil {
		t.Fatalf("ordinary completion after rejection: %v", e)
	}
	// Cancellation wins over an in-flight continuation and cannot be undone.
	reverse := topology.Migration{ID: "many_steps_cancel", Module: module, Namespace: namespace, Partition: 0, Generation: 2, Source: "two", Target: "one", Phase: topology.Copying}
	reversePayload, e := json.Marshal(reverse)
	if e != nil {
		t.Fatal(e)
	}
	reverseHash := corecoord.WorkflowFreshnessHash(corecoord.PartitionOperation, 1, reversePayload, time.Time{}, "", 0)
	reverseWorkflow, reverseTask := uuid.New(), uuid.New()
	reverseRequest := request
	reverseRequest.ID = reverseWorkflow
	reverseRequest.IdempotencyKey = "cancel-continuation"
	reverseRequest.InputHash = reverseHash[:]
	reverseRequest.Root.ID = reverseTask
	reverseRequest.Root.Payload = reversePayload
	if _, _, e = StartCoordinatorWorkflow(ctx, pools["catalog"], reverseRequest); e != nil {
		t.Fatal(e)
	}
	claims, e = ClaimTasks(ctx, pools["catalog"], owner, epoch, []string{corecoord.PartitionTaskClass}, 1, time.Minute, time.Hour)
	if e != nil || len(claims) != 1 {
		t.Fatalf("reverse claim %v %v", claims, e)
	}
	if e = CancelCoordinatorWorkflow(ctx, pools["catalog"], corecoord.PartitionTaskClass, owner, epoch, reverseWorkflow, time.Hour); e != nil {
		t.Fatal(e)
	}
	if e = CompleteCoordinatorTask(ctx, pools["catalog"], reverseTask, owner, epoch, claims[0].FencingToken, 2, 1, time.Hour, corecoord.TaskOutcome{Continue: true}); !errors.Is(e, ErrTaskNotOwned) {
		t.Fatalf("cancelled continuation: %v", e)
	}
	cancelled, e := GetCoordinatorWorkflowStatus(ctx, pools["catalog"], corecoord.PartitionTaskClass, owner, epoch, reverseWorkflow)
	if e != nil || cancelled.State != "cancelled" {
		t.Fatalf("cancellation not durable: %+v %v", cancelled, e)
	}
}
