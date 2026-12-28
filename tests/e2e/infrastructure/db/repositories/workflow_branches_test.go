//go:build core_test_sources

package repositories

import (
	"context"
	"crypto/sha256"
	"fmt"
	admissioncoord "github.com/Zubrium/core/v3/domain/coordination"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/domain/coordination"
	sqlite "github.com/Zubrium/core/v3/infrastructure/db/adapters/sqlite"
	"github.com/google/uuid"
)

func TestWorkflowFailurePreservesIndependentBranch(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	d, e := sqlite.OpenSQLite(ctx, sqlite.SQLiteConfig{Path: filepath.Join(dir, "graph.db"), MaxConnections: 4, BusyTimeout: time.Second})
	if e != nil {
		t.Fatal(e)
	}
	defer d.Close()
	pool := d.RelationalPool()
	owner := uuid.New()
	epoch, e := RegisterCoordinatorInstance(ctx, pool, owner, fmt.Sprintf("%064x", 12), time.Minute, time.Hour)
	if e != nil {
		t.Fatal(e)
	}
	payload := []byte(`{"test":true}`)
	hash := sha256.Sum256([]byte("operation.test\x001\x00" + string(payload)))
	id, root := uuid.New(), uuid.New()
	req := coordination.WorkflowRequest{Admission: admissioncoord.AdmissionPolicy{Freshness: admissioncoord.FreshnessPolicy{Mode: admissioncoord.KeepUntilComplete}, Mode: admissioncoord.AllowQueued, MaxPending: 10000}, ID: id, Owner: owner, OwnerClassID: "worker.test", IdempotencyKey: "independent-branches",
		InputHash: hash[:], ConfigEpoch: epoch, Retention: time.Hour, Root: coordination.TaskRequest{ID: root, Kind: coordination.TaskKindOperation,
			Operation: &coordination.OperationRef{ClassID: "worker.test", ID: "operation.test", Version: 1}, Payload: payload, MaxAttempts: 1}}
	if _, _, e = StartCoordinatorWorkflow(ctx, pool, req); e != nil {
		t.Fatal(e)
	}
	claim := func() []Task {
		t.Helper()
		tasks, e := ClaimTasks(ctx, pool, owner, epoch, []string{"worker.test"}, 10, time.Minute, time.Hour)
		if e != nil {
			t.Fatal(e)
		}
		return tasks
	}
	tasks := claim()
	if len(tasks) != 1 {
		t.Fatalf("root: %v", tasks)
	}
	child := func(key string) coordination.TaskChild {
		return coordination.TaskChild{Kind: coordination.TaskKindOperation, Operation: &coordination.OperationRef{ClassID: "worker.test", ID: "operation.test", Version: 1}, EmissionKey: key, Payload: payload, MaxAttempts: 1}
	}
	join := coordination.TaskChild{Kind: coordination.TaskKindJoin, EmissionKey: "join", DependsOnEmissions: []string{"a", "b"}, Payload: []byte(`{}`)}
	if e = CompleteCoordinatorTask(ctx, pool, root, owner, epoch, tasks[0].FencingToken, 10, 5, time.Hour, coordination.TaskOutcome{Result: payload, Children: []coordination.TaskChild{child("a"), child("b"), join}}); e != nil {
		t.Fatal(e)
	}
	tasks = claim()
	if len(tasks) != 2 {
		t.Fatalf("branches: %v", tasks)
	}
	if e = FailTask(ctx, pool, tasks[0].ID, owner, epoch, tasks[0].FencingToken, "test_failed", false, 0, time.Hour); e != nil {
		t.Fatal(e)
	}
	status, e := GetCoordinatorWorkflowStatus(ctx, pool, "worker.test", owner, epoch, id)
	if e != nil || status.State != "running" {
		t.Fatalf("independent branch stopped: %+v %v", status, e)
	}
	if e = CompleteCoordinatorTask(ctx, pool, tasks[1].ID, owner, epoch, tasks[1].FencingToken, 10, 5, time.Hour, coordination.TaskOutcome{Result: payload}); e != nil {
		t.Fatal(e)
	}
	status, e = GetCoordinatorWorkflowStatus(ctx, pool, "worker.test", owner, epoch, id)
	if e != nil || status.State != "failed" {
		t.Fatalf("final: %+v %v", status, e)
	}
	var state, reason string
	if e = pool.QueryRow(ctx, `SELECT state,error_code FROM coordination.tasks WHERE workflow_id=$1 AND emission_key='join'`, id).Scan(&state, &reason); e != nil || state != "cancelled" || reason != "dependency_failed" {
		t.Fatalf("join: %s %s %v", state, reason, e)
	}
}

func TestWorkflowLeaseExpiryPreservesIndependentBranch(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	d, e := sqlite.OpenSQLite(ctx, sqlite.SQLiteConfig{Path: filepath.Join(dir, "graph.db"), MaxConnections: 4, BusyTimeout: time.Second})
	if e != nil {
		t.Fatal(e)
	}
	defer d.Close()
	pool := d.RelationalPool()
	owner := uuid.New()
	epoch, e := RegisterCoordinatorInstance(ctx, pool, owner, fmt.Sprintf("%064x", 12), time.Minute, time.Hour)
	if e != nil {
		t.Fatal(e)
	}
	payload := []byte(`{"test":true}`)
	hash := sha256.Sum256([]byte("operation.test\x001\x00" + string(payload)))
	id, root := uuid.New(), uuid.New()
	req := coordination.WorkflowRequest{Admission: admissioncoord.AdmissionPolicy{Freshness: admissioncoord.FreshnessPolicy{Mode: admissioncoord.KeepUntilComplete}, Mode: admissioncoord.AllowQueued, MaxPending: 10000}, ID: id, Owner: owner, OwnerClassID: "worker.test", IdempotencyKey: "independent-branches",
		InputHash: hash[:], ConfigEpoch: epoch, Retention: time.Hour, Root: coordination.TaskRequest{ID: root, Kind: coordination.TaskKindOperation,
			Operation: &coordination.OperationRef{ClassID: "worker.test", ID: "operation.test", Version: 1}, Payload: payload, MaxAttempts: 1}}
	if _, _, e = StartCoordinatorWorkflow(ctx, pool, req); e != nil {
		t.Fatal(e)
	}
	claim := func() []Task {
		t.Helper()
		tasks, e := ClaimTasks(ctx, pool, owner, epoch, []string{"worker.test"}, 10, time.Minute, time.Hour)
		if e != nil {
			t.Fatal(e)
		}
		return tasks
	}
	tasks := claim()
	if len(tasks) != 1 {
		t.Fatalf("root: %v", tasks)
	}
	child := func(key string) coordination.TaskChild {
		return coordination.TaskChild{Kind: coordination.TaskKindOperation, Operation: &coordination.OperationRef{ClassID: "worker.test", ID: "operation.test", Version: 1}, EmissionKey: key, Payload: payload, MaxAttempts: 1}
	}
	join := coordination.TaskChild{Kind: coordination.TaskKindJoin, EmissionKey: "join", DependsOnEmissions: []string{"a", "b"}, Payload: []byte(`{}`)}
	if e = CompleteCoordinatorTask(ctx, pool, root, owner, epoch, tasks[0].FencingToken, 10, 5, time.Hour, coordination.TaskOutcome{Result: payload, Children: []coordination.TaskChild{child("a"), child("b"), join}}); e != nil {
		t.Fatal(e)
	}
	tasks = claim()
	if len(tasks) != 2 {
		t.Fatalf("branches: %v", tasks)
	}
	if _, e = pool.Exec(ctx, `UPDATE coordination.tasks SET lease_until=clock_timestamp() WHERE task_id=$1`, tasks[0].ID); e != nil {
		t.Fatal(e)
	}
	if got := claim(); len(got) != 0 {
		t.Fatalf("unexpected claims: %v", got)
	}

	status, e := GetCoordinatorWorkflowStatus(ctx, pool, "worker.test", owner, epoch, id)
	if e != nil || status.State != "running" {
		t.Fatalf("independent branch stopped: %+v %v", status, e)
	}
	if e = CompleteCoordinatorTask(ctx, pool, tasks[1].ID, owner, epoch, tasks[1].FencingToken, 10, 5, time.Hour, coordination.TaskOutcome{Result: payload}); e != nil {
		t.Fatal(e)
	}
	status, e = GetCoordinatorWorkflowStatus(ctx, pool, "worker.test", owner, epoch, id)
	if e != nil || status.State != "failed" {
		t.Fatalf("final: %+v %v", status, e)
	}
	var state, reason string
	if e = pool.QueryRow(ctx, `SELECT state,error_code FROM coordination.tasks WHERE workflow_id=$1 AND emission_key='join'`, id).Scan(&state, &reason); e != nil || state != "cancelled" || reason != "dependency_failed" {
		t.Fatalf("join: %s %s %v", state, reason, e)
	}
}
