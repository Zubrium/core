//go:build core_test_sources

package coordinator

import (
	"context"
	admissioncoord "github.com/Zubrium/core/v3/domain/coordination"
	"testing"
	"time"

	corecoord "github.com/Zubrium/core/v3/domain/coordination"
	"github.com/google/uuid"
)

type repairWorkflowStore struct {
	WorkflowStore
	WorkflowControlStore
	request  corecoord.WorkflowRequest
	workflow corecoord.Workflow
	retries  int
}

func (s *repairWorkflowStore) StartWorkflow(_ context.Context, r corecoord.WorkflowRequest) (corecoord.Workflow, bool, error) {
	s.request = r
	return s.workflow, false, nil
}
func (s *repairWorkflowStore) GetWorkflow(context.Context, string, uuid.UUID, int64, uuid.UUID) (corecoord.Workflow, error) {
	return s.workflow, nil
}
func (s *repairWorkflowStore) RetryTask(context.Context, uuid.UUID, uuid.UUID, uuid.UUID, int64) error {
	s.retries++
	s.workflow.State = "queued"
	return nil
}

func TestFileRepairSchedulingGenerationAndCooling(t *testing.T) {
	id := uuid.NewString()
	store := &repairWorkflowStore{workflow: corecoord.Workflow{ID: uuid.New(), RootTaskID: uuid.New(), OwnerClassID: FileRepairTaskClass, State: "failed", UpdatedAt: time.Now()}}
	client, err := NewWorkflowClient(WorkflowClientConfig{Admission: admissioncoord.AdmissionPolicy{Freshness: admissioncoord.FreshnessPolicy{Mode: admissioncoord.KeepUntilComplete}, Mode: admissioncoord.AllowQueued, MaxPending: 10000}, Store: store, TaskClass: FileRepairTaskClass, TaskClasses: []string{FileRepairTaskClass}, InstanceID: uuid.New(), ConfigEpoch: 1, MaxAttempts: 3, Retention: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	if err = ScheduleFileRepair(context.Background(), client, id, 1, time.Minute); err != nil || store.retries != 0 {
		t.Fatalf("cooling: %v retries=%d", err, store.retries)
	}
	first := store.request.IdempotencyKey
	store.workflow.UpdatedAt = time.Now().Add(-time.Hour)
	if err = ScheduleFileRepair(context.Background(), client, id, 2, time.Minute); err != nil || store.retries != 1 {
		t.Fatalf("retry: %v retries=%d", err, store.retries)
	}
	if store.request.IdempotencyKey == first {
		t.Fatal("new generation reused old workflow")
	}
	if err = ScheduleFileRepair(context.Background(), client, id, 0, time.Minute); err == nil {
		t.Fatal("invalid generation accepted")
	}
}
