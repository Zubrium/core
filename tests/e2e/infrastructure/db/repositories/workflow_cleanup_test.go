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

func TestWorkflowCleanupSurvivesCancellationAndRestart(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	if e := os.Chmod(dir, 0700); e != nil {
		t.Fatal(e)
	}
	cfg := sqlite.SQLiteConfig{Path: filepath.Join(dir, "cleanup.db"), MaxConnections: 4, BusyTimeout: time.Second}
	d, e := sqlite.OpenSQLite(ctx, cfg)
	if e != nil {
		t.Fatal(e)
	}
	pool := d.RelationalPool()
	owner := uuid.New()
	epoch, e := RegisterCoordinatorInstance(ctx, pool, owner, fmt.Sprintf("%064x", 19), time.Minute, time.Hour)
	if e != nil {
		t.Fatal(e)
	}
	id, root := uuid.New(), uuid.New()
	payload := []byte(`{"test":true}`)
	hash := sha256.Sum256([]byte("operation.test\x001\x00" + string(payload)))
	op := &coordination.OperationRef{ClassID: "worker.test", ID: "operation.test", Version: 1}
	req := coordination.WorkflowRequest{Admission: admissioncoord.AdmissionPolicy{Freshness: admissioncoord.FreshnessPolicy{Mode: admissioncoord.KeepUntilComplete}, Mode: admissioncoord.AllowQueued, MaxPending: 10000}, ID: id, Owner: owner, OwnerClassID: "worker.test", IdempotencyKey: "cleanup-restart", InputHash: hash[:],
		ConfigEpoch: epoch, Retention: time.Hour, Root: coordination.TaskRequest{ID: root, Kind: coordination.TaskKindOperation, Operation: op, Payload: payload, MaxAttempts: 1}}
	if _, _, e = StartCoordinatorWorkflow(ctx, pool, req); e != nil {
		t.Fatal(e)
	}
	claim := func() []Task {
		t.Helper()
		v, e := ClaimTasks(ctx, pool, owner, epoch, []string{"worker.test"}, 10, time.Minute, time.Hour)
		if e != nil {
			t.Fatal(e)
		}
		return v
	}
	tasks := claim()
	if len(tasks) != 1 {
		t.Fatal(tasks)
	}
	children := []coordination.TaskChild{
		{Kind: coordination.TaskKindOperation, Operation: op, EmissionKey: "work", Payload: payload, MaxAttempts: 1},
		{Kind: coordination.TaskKindOperation, Operation: op, EmissionKey: "cleanup", Payload: payload, MaxAttempts: 2, Cleanup: true, DependsOnEmissions: []string{"work"}},
	}
	if e = CompleteCoordinatorTask(ctx, pool, root, owner, epoch, tasks[0].FencingToken, 10, 5, time.Hour, coordination.TaskOutcome{Result: payload, Children: children}); e != nil {
		t.Fatal(e)
	}
	tasks = claim()
	if len(tasks) != 1 || tasks[0].Cleanup {
		t.Fatal(tasks)
	}
	if e = CancelCoordinatorWorkflow(ctx, pool, "worker.test", owner, epoch, id, time.Hour); e != nil {
		t.Fatal(e)
	}
	if e = CompleteCoordinatorTask(ctx, pool, tasks[0].ID, owner, epoch, tasks[0].FencingToken, 10, 5, time.Hour, coordination.TaskOutcome{Result: payload}); e == nil {
		t.Fatal("cancelled task completed")
	}
	status, e := GetCoordinatorWorkflowStatus(ctx, pool, "worker.test", owner, epoch, id)
	if e != nil || status.State != "running" || status.Outcome != "cancelled" || status.Cleanup != "pending" {
		t.Fatalf("before restart: %+v %v", status, e)
	}
	if e = d.Close(); e != nil {
		t.Fatal(e)
	}
	d, e = sqlite.OpenSQLite(ctx, cfg)
	if e != nil {
		t.Fatal(e)
	}
	defer d.Close()
	pool = d.RelationalPool()
	tasks = claim()
	if len(tasks) != 1 || !tasks[0].Cleanup {
		t.Fatalf("cleanup: %+v", tasks)
	}
	if e = CompleteCoordinatorTask(ctx, pool, tasks[0].ID, owner, epoch, tasks[0].FencingToken, 10, 5, time.Hour, coordination.TaskOutcome{Result: payload}); e != nil {
		t.Fatal(e)
	}
	status, e = GetCoordinatorWorkflowStatus(ctx, pool, "worker.test", owner, epoch, id)
	if e != nil || status.State != "cancelled" || status.Outcome != "cancelled" || status.Cleanup != "succeeded" || status.Progress.Completed != status.Progress.Total {
		t.Fatalf("final: %+v %v", status, e)
	}
}
