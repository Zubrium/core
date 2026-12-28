//go:build core_test_sources

package sqlite

import (
	"context"
	"errors"
	admissioncoord "github.com/Zubrium/core/v3/domain/coordination"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	coordinator "github.com/Zubrium/core/v3/application/coordination"
	corecoord "github.com/Zubrium/core/v3/domain/coordination"
	sqldb "github.com/Zubrium/core/v3/infrastructure/db"
	"github.com/Zubrium/core/v3/infrastructure/db/repositories"
	"github.com/google/uuid"
)

type deadlineOnceStore struct {
	repositories.CoordinatorStore
	calls     atomic.Int32
	commits   atomic.Int32
	committed chan struct{}
}

func (s *deadlineOnceStore) Complete(ctx context.Context, taskID, owner uuid.UUID, epoch, token int64,
	maxTasks, maxChildren int, retention time.Duration, outcome corecoord.TaskOutcome) error {
	if s.calls.Add(1) == 1 {
		<-ctx.Done()
		return ctx.Err()
	}
	err := s.CoordinatorStore.Complete(ctx, taskID, owner, epoch, token, maxTasks, maxChildren, retention, outcome)
	if err == nil {
		s.commits.Add(1)
		select {
		case s.committed <- struct{}{}:
		default:
		}
	}
	return err
}

func TestSQLiteRecoversTaskAfterUnconfirmedCompletion(t *testing.T) {
	root := t.TempDir()
	if err := os.Chmod(root, 0700); err != nil {
		t.Fatal(err)
	}
	db, err := OpenSQLite(context.Background(), SQLiteConfig{Path: filepath.Join(root, "core.db"), MaxConnections: 4, BusyTimeout: 40 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	store := &deadlineOnceStore{CoordinatorStore: repositories.CoordinatorStore{Pool: db.RelationalPool()}, committed: make(chan struct{}, 1)}
	svc, err := coordinator.NewService(coordinator.ServiceConfig{
		Store: store, Fingerprint: strings.Repeat("a", 64), InstanceLease: 3 * time.Second,
		HeartbeatInterval: 100 * time.Millisecond, RetryBase: 10 * time.Millisecond,
		RetryMaximum: time.Second, MaxAttempts: 3, MaxWorkflowTasks: 10,
		MaxChildrenPerTask: 2, WorkflowRetention: time.Hour, TaskClasses: []string{"test.worker"}, Admissions: admissioncoord.UniformAdmission([]string{"test.worker"}, admissioncoord.AdmissionPolicy{Freshness: admissioncoord.FreshnessPolicy{Mode: admissioncoord.KeepUntilComplete}, Mode: admissioncoord.AllowQueued, MaxPending: 10000}),
		Pools: []coordinator.TaskPoolConfig{{ClassID: "test.worker", Enabled: true, Concurrency: 1,
			LeaseDuration: 3 * time.Second, TaskTimeout: time.Second, PollInterval: 20 * time.Millisecond,
			Executor: coordinator.OperationExecutorFunc(func(context.Context, coordinator.Task) (corecoord.TaskOutcome, error) {
				return corecoord.TaskOutcome{Result: []byte(`{"ok":true}`)}, nil
			}),
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := svc.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	if err := svc.Activate(context.Background()); err != nil {
		t.Fatal(err)
	}
	client, err := svc.NewWorkflowClient("test.worker")
	if err != nil {
		t.Fatal(err)
	}
	request := coordinator.WorkflowStartRequest{OperationID: "run", ContractVersion: 1, IdempotencyKey: "ack-deadline", Payload: []byte(`{}`)}
	receipt, err := client.Start(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case failure := <-svc.Errors():
			t.Fatalf("Coordinator stopped during recovery: %v", failure)
		default:
		}
		workflow, err := client.Get(context.Background(), receipt.WorkflowID)
		if errors.Is(err, sqldb.ErrBusy) {
			time.Sleep(20 * time.Millisecond)
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		if workflow.State == "succeeded" {
			select {
			case <-store.committed:
			case <-time.After(time.Second):
				t.Fatal("successful completion not observed")
			}
			if store.calls.Load() < 2 || store.commits.Load() != 1 {
				t.Fatalf("completion attempts = %d, commits = %d", store.calls.Load(), store.commits.Load())
			}
			var taskCount int
			if err := db.RelationalPool().QueryRow(context.Background(), `SELECT count(*) FROM coordination.tasks WHERE workflow_id=$1`, receipt.WorkflowID).Scan(&taskCount); err != nil || taskCount != 1 {
				t.Fatalf("task count = %d, error = %v", taskCount, err)
			}
			replay, err := client.Start(context.Background(), request)
			if err != nil || replay.Created || replay.WorkflowID != receipt.WorkflowID {
				t.Fatalf("idempotent replay = %+v, %v", replay, err)
			}
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("workflow did not recover after the task lease expired")
}
