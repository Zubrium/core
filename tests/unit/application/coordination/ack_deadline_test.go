//go:build core_test_sources

package coordinator

import (
	"context"
	"testing"
	"time"

	corecoord "github.com/Zubrium/core/v2/domain/coordination"
	"github.com/google/uuid"
)

type unconfirmedFailureStore struct {
	*fakeTaskStore
}

func (s unconfirmedFailureStore) Fail(ctx context.Context, id, owner uuid.UUID, epoch, token int64,
	code string, retryable bool, delay, retention time.Duration) error {
	_ = s.fakeTaskStore.Fail(ctx, id, owner, epoch, token, code, retryable, delay, retention)
	return context.DeadlineExceeded
}

func TestTaskExecutorDefersUnconfirmedWritesToLeaseRecovery(t *testing.T) {
	for _, stage := range []string{"complete", "fail"} {
		t.Run(stage, func(t *testing.T) {
			owner := uuid.New()
			store := &fakeTaskStore{
				task: workerTestTask(owner), completeCh: make(chan corecoord.TaskOutcome, 1),
				failCh: make(chan TaskFailure, 1), completeErr: context.DeadlineExceeded,
			}
			var taskStore TaskStore = store
			if stage == "fail" {
				taskStore = unconfirmedFailureStore{store}
			}
			handler := func(context.Context, Task) (corecoord.TaskOutcome, error) {
				if stage == "fail" {
					return corecoord.TaskOutcome{}, NewTaskFailure("fixture_failed", true)
				}
				return corecoord.TaskOutcome{Result: []byte(`{}`)}, nil
			}
			pool, err := NewTaskExecutor(taskStore, workerTestConfig(owner), testExecutorFor(map[string]TestTaskHandler{
				operationHandlerKey("worker.example", "inspect", 1): handler,
			}))
			if err != nil {
				t.Fatal(err)
			}
			if err := pool.Start(context.Background()); err != nil {
				t.Fatal(err)
			}
			defer func() {
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				if err := pool.Close(ctx); err != nil {
					t.Error(err)
				}
			}()
			if stage == "complete" {
				select {
				case <-store.completeCh:
				case <-time.After(time.Second):
					t.Fatal("completion not attempted")
				}
			} else {
				select {
				case <-store.failCh:
				case <-time.After(time.Second):
					t.Fatal("failure recording not attempted")
				}
			}
			select {
			case failure := <-pool.Errors():
				t.Fatalf("unconfirmed write stopped the pool: %v", failure)
			case <-time.After(100 * time.Millisecond):
			}
			if !pool.Healthy() {
				t.Fatal("pool stopped after an unconfirmed write")
			}
		})
	}
}
