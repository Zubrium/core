//go:build core_test_sources

package coordinator

import (
	"context"
	admissioncoord "github.com/Zubrium/core/v3/domain/coordination"
	"sync"
	"testing"
	"time"

	corecoord "github.com/Zubrium/core/v3/domain/coordination"
	"github.com/google/uuid"
)

type statusStore struct {
	mu        sync.Mutex
	owner, id uuid.UUID
	state     string
	reads     chan struct{}
}

func (s *statusStore) StartWorkflow(context.Context, corecoord.WorkflowRequest) (corecoord.Workflow, bool, error) {
	panic("unexpected")
}
func (s *statusStore) GetWorkflow(context.Context, string, uuid.UUID, int64, uuid.UUID) (corecoord.Workflow, error) {
	panic("status must not load results")
}
func (s *statusStore) CancelWorkflow(context.Context, string, uuid.UUID, int64, uuid.UUID, time.Duration) error {
	panic("unexpected")
}
func (s *statusStore) GetWorkflowStatus(ctx context.Context, class string, owner uuid.UUID, epoch int64, id uuid.UUID) (corecoord.WorkflowStatus, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if class != "engine.test" || owner != s.owner || epoch != 1 || id != s.id {
		return corecoord.WorkflowStatus{}, corecoord.ErrTaskMissing
	}
	select {
	case s.reads <- struct{}{}:
	default:
	}
	return corecoord.WorkflowStatus{ID: id, State: s.state}, nil
}

func (s *statusStore) GetWorkflowState(ctx context.Context, class string, owner uuid.UUID, epoch int64, id uuid.UUID) (string, error) {
	status, err := s.GetWorkflowStatus(ctx, class, owner, epoch, id)
	return status.State, err
}

func TestWorkflowWaitRecoversLostNotificationAndChecksOwner(t *testing.T) {
	store := &statusStore{owner: uuid.New(), id: uuid.New(), state: "running", reads: make(chan struct{}, 1)}
	c, err := NewWorkflowClient(WorkflowClientConfig{Admission: admissioncoord.AdmissionPolicy{Freshness: admissioncoord.FreshnessPolicy{Mode: admissioncoord.KeepUntilComplete}, Mode: admissioncoord.AllowQueued, MaxPending: 10000}, Store: store, TaskClass: "engine.test", TaskClasses: []string{"engine.test"}, InstanceID: store.owner, ConfigEpoch: 1, MaxAttempts: 1, Retention: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	c.changes = newWorkflowWake()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err = c.Status(ctx, uuid.New()); err != corecoord.ErrTaskMissing {
		t.Fatalf("foreign workflow: %v", err)
	}
	done := make(chan error, 1)
	go func() {
		status, err := c.Wait(ctx, store.id, time.Millisecond)
		if err == nil && status.State != "succeeded" {
			err = corecoord.ErrInvalid
		}
		done <- err
	}()
	<-store.reads
	store.mu.Lock()
	store.state = "succeeded"
	store.mu.Unlock()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	cancelled, stop := context.WithCancel(context.Background())
	stop()
	if _, err := c.Wait(cancelled, store.id, time.Second); err != context.Canceled {
		t.Fatalf("cancel: %v", err)
	}
}

func TestWorkflowSubscriptionTerminalAndCancellation(t *testing.T) {
	store := &statusStore{owner: uuid.New(), id: uuid.New(), state: "queued", reads: make(chan struct{}, 1)}
	c, err := NewWorkflowClient(WorkflowClientConfig{Admission: admissioncoord.AdmissionPolicy{Freshness: admissioncoord.FreshnessPolicy{Mode: admissioncoord.KeepUntilComplete}, Mode: admissioncoord.AllowQueued, MaxPending: 10000}, Store: store, TaskClass: "engine.test", TaskClasses: []string{"engine.test"}, InstanceID: store.owner, ConfigEpoch: 1, MaxAttempts: 1, Retention: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	c.changes = newWorkflowWake()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	ch, err := c.Subscribe(ctx, store.id, time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if first := <-ch; first.Status.State != "queued" {
		t.Fatalf("initial: %+v", first)
	}
	store.mu.Lock()
	store.state = "failed"
	store.mu.Unlock()
	c.changes.notify(store.id)
	next, ok := <-ch
	if !ok || next.Err != nil || next.Status.State != "failed" {
		t.Fatalf("terminal: %+v %v", next, ok)
	}
	if _, ok = <-ch; ok {
		t.Fatal("subscription not closed")
	}
	store.mu.Lock()
	store.state = "running"
	store.mu.Unlock()
	ctx2, stop := context.WithCancel(context.Background())
	ch, err = c.Subscribe(ctx2, store.id, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	stop()
	for range ch {
	}
}
