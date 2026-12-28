//go:build core_test_sources

package repositories

import (
	"context"
	"errors"
	admissioncoord "github.com/Zubrium/core/v3/domain/coordination"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/domain/coordination"
	sqlite "github.com/Zubrium/core/v3/infrastructure/db/adapters/sqlite"
	"github.com/google/uuid"
)

func TestScheduledWorkflowWaitsAndBindsReplay(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	db, err := sqlite.OpenSQLite(ctx, sqlite.SQLiteConfig{Path: filepath.Join(dir, "schedule.db"), MaxConnections: 4, BusyTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	pool := db.RelationalPool()
	owner := uuid.New()
	epoch, err := RegisterCoordinatorInstance(ctx, pool, owner, "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", time.Minute, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	at := time.Now().UTC().Add(time.Second).Truncate(time.Microsecond)
	payload := []byte(`{"scheduled":true}`)
	hash := coordination.WorkflowInputHash("operation.test", 1, payload, at)
	req := coordination.WorkflowRequest{Admission: admissioncoord.AdmissionPolicy{Freshness: admissioncoord.FreshnessPolicy{Mode: admissioncoord.KeepUntilComplete}, Mode: admissioncoord.Scheduled, MaxPending: 10000}, ID: uuid.New(), Owner: owner, OwnerClassID: "worker.test", IdempotencyKey: "scheduled", InputHash: hash[:], ConfigEpoch: epoch, Retention: time.Hour,
		Root: coordination.TaskRequest{ID: uuid.New(), Kind: coordination.TaskKindOperation, Operation: &coordination.OperationRef{ClassID: "worker.test", ID: "operation.test", Version: 1}, Payload: payload, MaxAttempts: 2, AvailableAt: at}}
	if _, created, err := StartCoordinatorWorkflow(ctx, pool, req); err != nil || !created {
		t.Fatalf("start created=%v err=%v", created, err)
	}
	claim := func() []Task {
		t.Helper()
		tasks, err := ClaimTasks(ctx, pool, owner, epoch, []string{"worker.test"}, 1, time.Minute, time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		return tasks
	}
	if tasks := claim(); len(tasks) != 0 {
		t.Fatalf("premature claim: %+v", tasks)
	}
	if _, created, err := StartCoordinatorWorkflow(ctx, pool, req); err != nil || created {
		t.Fatalf("replay created=%v err=%v", created, err)
	}
	req.Root.AvailableAt = at.Add(time.Second)
	changed := coordination.WorkflowInputHash("operation.test", 1, payload, req.Root.AvailableAt)
	req.InputHash = changed[:]
	if _, _, err := StartCoordinatorWorkflow(ctx, pool, req); !errors.Is(err, coordination.ErrConflict) {
		t.Fatalf("changed schedule: %v", err)
	}
	time.Sleep(time.Until(at.Add(20 * time.Millisecond)))
	tasks := claim()
	if len(tasks) != 1 || tasks[0].Attempts != 1 {
		t.Fatalf("due claim: %+v", tasks)
	}
}
