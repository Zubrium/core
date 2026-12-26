package coordinator

import (
	"context"
	"sync"
	"time"
)

// taskWake broadcasts local commits to a single task class. Durable polling
// remains necessary for work committed by other processes or after a restart.
type taskWake struct {
	mu sync.Mutex
	ch chan struct{}
}

func newTaskWake() *taskWake { return &taskWake{ch: make(chan struct{})} }

func (w *taskWake) subscribe() <-chan struct{} {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.ch
}

func (w *taskWake) notify() {
	w.mu.Lock()
	close(w.ch)
	w.ch = make(chan struct{})
	w.mu.Unlock()
}

func waitForTask(ctx context.Context, wake <-chan struct{}, duration time.Duration) bool {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-wake:
		return true
	case <-timer.C:
		return true
	}
}
