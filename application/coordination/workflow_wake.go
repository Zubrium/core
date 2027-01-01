package coordinator

import (
	"sync"

	"github.com/google/uuid"
)

// workflowWake signals only observers of the committed workflow. Entries live
// only while a local caller is waiting. Polling still observes remote commits.
type workflowWake struct {
	mu      sync.Mutex
	entries map[uuid.UUID]*workflowWakeEntry
}

type workflowWakeEntry struct {
	ch   chan struct{}
	refs int
}

func newWorkflowWake() *workflowWake {
	return &workflowWake{entries: make(map[uuid.UUID]*workflowWakeEntry)}
}

func (w *workflowWake) acquire(id uuid.UUID) (*workflowWakeEntry, func()) {
	w.mu.Lock()
	e := w.entries[id]
	if e == nil {
		e = &workflowWakeEntry{ch: make(chan struct{})}
		w.entries[id] = e
	}
	e.refs++
	w.mu.Unlock()
	return e, sync.OnceFunc(func() {
		w.mu.Lock()
		defer w.mu.Unlock()
		e.refs--
		if e.refs == 0 {
			delete(w.entries, id)
		}
	})
}

func (w *workflowWake) current(e *workflowWakeEntry) <-chan struct{} {
	w.mu.Lock()
	defer w.mu.Unlock()
	return e.ch
}

func (w *workflowWake) notify(id uuid.UUID) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if e := w.entries[id]; e != nil {
		close(e.ch)
		e.ch = make(chan struct{})
	}
}
