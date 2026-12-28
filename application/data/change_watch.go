package data

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/Zubrium/core/v3/application/resource"
	data "github.com/Zubrium/core/v3/domain/data"
)

// ChangeWatchConfig enables bounded, best-effort record notifications.
// Polling the authoritative store also observes writes from other processes.
type ChangeWatchConfig struct {
	MaxSubscribers int
	PollInterval   time.Duration
}
type changeEntry struct {
	wake chan struct{}
	refs int
}
type changeWatch struct {
	mu    sync.Mutex
	cfg   ChangeWatchConfig
	count int
	keys  map[data.Key]*changeEntry
}
type RecordChange struct {
	Record *data.Record
	Err    error
}

func newChangeWatch(cfg ChangeWatchConfig) (*changeWatch, error) {
	if cfg.MaxSubscribers < 1 || cfg.MaxSubscribers > 65536 || cfg.PollInterval <= 0 || cfg.PollInterval > time.Hour {
		return nil, ErrModuleDataInvalid
	}
	return &changeWatch{cfg: cfg, keys: make(map[data.Key]*changeEntry)}, nil
}
func (w *changeWatch) acquire(key data.Key) (*changeEntry, func(), error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.count >= w.cfg.MaxSubscribers {
		return nil, nil, resource.ErrOverloaded
	}
	e := w.keys[key]
	if e == nil {
		e = &changeEntry{wake: make(chan struct{})}
		w.keys[key] = e
	}
	e.refs++
	w.count++
	return e, func() {
		w.mu.Lock()
		defer w.mu.Unlock()
		e.refs--
		w.count--
		if e.refs == 0 {
			delete(w.keys, key)
		}
	}, nil
}
func (w *changeWatch) signal(key data.Key) {
	if w == nil {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if e := w.keys[key]; e != nil {
		close(e.wake)
		e.wake = make(chan struct{})
	}
}
func (w *changeWatch) wake(e *changeEntry) <-chan struct{} {
	w.mu.Lock()
	defer w.mu.Unlock()
	return e.wake
}

// SubscribeChanges sends the current record (nil when absent) and subsequent
// changes. A slow consumer receives the latest observed state. Notifications
// are hints; every observation is read from authoritative storage.
func (s *Store) SubscribeChanges(ctx context.Context, key ModuleDataKey) (<-chan RecordChange, error) {
	if ctx == nil || !s.validateKey(key) {
		return nil, ErrModuleDataInvalid
	}
	w := s.namespaces[key.Namespace].watch
	if w == nil {
		return nil, ErrModuleDataInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	e, release, err := w.acquire(key)
	if err != nil {
		return nil, err
	}
	out := make(chan RecordChange, 1)
	go func() {
		defer release()
		defer close(out)
		var previous data.Revision
		first := true
		timer := time.NewTicker(w.cfg.PollInterval)
		defer timer.Stop()
		for {
			wake := w.wake(e) // subscribe before reading to avoid losing a local commit
			r, err := s.Get(ctx, key)
			if err != nil && !errors.Is(err, ErrModuleDataNotFound) {
				if ctx.Err() == nil {
					select {
					case <-out:
					default:
					}
					select {
					case out <- RecordChange{Err: err}:
					case <-ctx.Done():
					}
				}
				return
			}
			var revision data.Revision
			var value *data.Record
			if err == nil {
				revision = r.Revision
				copy := cloneReadRecord(r)
				value = &copy
			}
			if first || revision != previous {
				// Replace a pending observation without blocking storage polling.
				select {
				case <-out:
				default:
				}
				select {
				case out <- RecordChange{Record: value}:
				case <-ctx.Done():
					return
				}
				previous = revision
				first = false
			}
			select {
			case <-ctx.Done():
				return
			case <-wake:
			case <-timer.C:
			}
		}
	}()
	return out, nil
}

// WaitForChange waits for a revision different from after. An absent record
// has the empty revision. The caller's context bounds the wait.
func (s *Store) WaitForChange(ctx context.Context, key ModuleDataKey, after data.Revision) (*data.Record, error) {
	if ctx == nil || !after.Valid() {
		return nil, ErrModuleDataInvalid
	}
	child, cancel := context.WithCancel(ctx)
	defer cancel()
	sub, err := s.SubscribeChanges(child, key)
	if err != nil {
		return nil, err
	}
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case change, ok := <-sub:
			if !ok {
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
				return nil, ErrModuleDataInvalid
			}
			if change.Err != nil {
				return nil, change.Err
			}
			var revision data.Revision
			if change.Record != nil {
				revision = change.Record.Revision
			}
			if revision != after {
				return change.Record, nil
			}
		}
	}
}

func (s *Store) notifyChanges(keys ...ModuleDataKey) {
	for _, key := range keys {
		s.namespaces[key.Namespace].watch.signal(key)
	}
}
