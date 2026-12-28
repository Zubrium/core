package resource

import (
	"context"
	"sync"
	"time"

	"github.com/Zubrium/core/v3/domain/data"
)

// KeyLimitConfig explicitly bounds active operations and waiting work. Queue
// limits count waiters, waiters touching a key, and total queued key references.
type KeyLimitConfig struct {
	MaxPerKey       int
	MaxActiveKeys   int
	MaxQueued       int
	MaxQueuedPerKey int
	MaxQueuedKeys   int
	WaitTimeout     time.Duration
}

type keyWaiter struct {
	keys     map[data.Key]struct{}
	ready    chan struct{}
	deadline time.Time
	granted  bool
	expired  bool
}

// KeyLimiter isolates keys before the storage pool. Batches acquire their
// entire key set atomically. Pending requests have FIFO precedence per key;
// unrelated requests can proceed if they do not consume reserved capacity.
type KeyLimiter struct {
	mu         sync.Mutex
	config     KeyLimitConfig
	active     map[data.Key]int
	queue      []*keyWaiter
	queuedKeys int
	perKey     map[data.Key]int
}

func NewKeyLimiter(cfg KeyLimitConfig) (*KeyLimiter, error) {
	if cfg.MaxPerKey < 1 || cfg.MaxPerKey > 65536 || cfg.MaxActiveKeys < 1 || cfg.MaxActiveKeys > 1000000 ||
		cfg.MaxQueued < 1 || cfg.MaxQueued > 4096 || cfg.MaxQueuedPerKey < 1 || cfg.MaxQueuedPerKey > cfg.MaxQueued ||
		cfg.MaxQueuedKeys < 1 || cfg.MaxQueuedKeys > 65536 || cfg.WaitTimeout <= 0 || cfg.WaitTimeout > time.Hour {
		return nil, ErrInvalid
	}
	return &KeyLimiter{config: cfg, active: make(map[data.Key]int), perKey: make(map[data.Key]int)}, nil
}

func (l *KeyLimiter) Acquire(ctx context.Context, keys ...data.Key) (func(), error) {
	if ctx == nil || len(keys) == 0 || len(keys) > 65536 || l == nil {
		return nil, ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	unique := make(map[data.Key]struct{}, len(keys))
	for _, k := range keys {
		unique[k] = struct{}{}
	}
	if len(unique) > l.config.MaxActiveKeys {
		return nil, ErrOverloaded
	}
	l.mu.Lock()
	if err := ctx.Err(); err != nil {
		l.mu.Unlock()
		return nil, err
	}
	if len(l.queue) > 0 {
		l.drain()
	}
	// drain leaves only blocked entries; they reserve their keys and free
	// distinct-key capacity so later arrivals cannot starve a batch.
	if l.canPass(unique) {
		l.grant(unique)
		l.mu.Unlock()
		return l.release(unique), nil
	}
	if len(l.queue) >= l.config.MaxQueued || len(unique) > l.config.MaxQueuedKeys-l.queuedKeys {
		l.mu.Unlock()
		return nil, ErrOverloaded
	}
	for k := range unique {
		if l.perKey[k] >= l.config.MaxQueuedPerKey {
			l.mu.Unlock()
			return nil, ErrOverloaded
		}
	}
	deadline := time.Now().Add(l.config.WaitTimeout)
	w := &keyWaiter{keys: unique, ready: make(chan struct{}), deadline: deadline}
	l.queue = append(l.queue, w)
	l.queuedKeys += len(unique)
	for k := range unique {
		l.perKey[k]++
	}
	l.mu.Unlock()
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	select {
	case <-w.ready:
		if err := ctx.Err(); err != nil {
			if w.granted {
				l.release(unique)()
			}
			return nil, err
		}
		if w.expired {
			return nil, ErrOverloaded
		}
		return l.release(unique), nil
	case <-ctx.Done():
		l.cancel(w)
		return nil, ctx.Err()
	case <-timer.C:
		l.cancel(w)
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return nil, ErrOverloaded
	}
}

// canPass checks current capacity and the reservations of earlier waiters.
// A reservation on an inactive key prevents later unrelated work from using the
// last active-key slots while an older multi-key request is waiting.
func (l *KeyLimiter) canPass(keys map[data.Key]struct{}) bool {
	reserved := make(map[data.Key]struct{})
	for _, w := range l.queue {
		for k := range w.keys {
			if _, ok := keys[k]; ok {
				return false
			}
			if l.active[k] == 0 {
				reserved[k] = struct{}{}
			}
		}
	}
	added := 0
	for k := range keys {
		if l.active[k] >= l.config.MaxPerKey {
			return false
		}
		if l.active[k] == 0 {
			added++
		}
	}
	return added <= l.config.MaxActiveKeys-len(l.active)-len(reserved)
}

func (l *KeyLimiter) grant(keys map[data.Key]struct{}) {
	for k := range keys {
		l.active[k]++
	}
}

func (l *KeyLimiter) remove(w *keyWaiter, index int) {
	copy(l.queue[index:], l.queue[index+1:])
	l.queue[len(l.queue)-1] = nil
	l.queue = l.queue[:len(l.queue)-1]
	l.queuedKeys -= len(w.keys)
	for k := range w.keys {
		l.perKey[k]--
		if l.perKey[k] == 0 {
			delete(l.perKey, k)
		}
	}
}

func (l *KeyLimiter) drain() {
	pending := l.queue
	l.queue = nil
	blocked := make(map[data.Key]struct{})
	reserved := make(map[data.Key]struct{})
	for _, w := range pending {
		if !time.Now().Before(w.deadline) {
			l.queuedKeys -= len(w.keys)
			for k := range w.keys {
				l.perKey[k]--
				if l.perKey[k] == 0 {
					delete(l.perKey, k)
				}
			}
			w.expired = true
			close(w.ready)
			continue
		}
		added := 0
		eligible := true
		for k := range w.keys {
			if _, ok := blocked[k]; ok || l.active[k] >= l.config.MaxPerKey {
				eligible = false
			}
			if l.active[k] == 0 {
				added++
			}
		}
		if added > l.config.MaxActiveKeys-len(l.active)-len(reserved) {
			eligible = false
		}
		if eligible {
			l.queuedKeys -= len(w.keys)
			for k := range w.keys {
				l.perKey[k]--
				if l.perKey[k] == 0 {
					delete(l.perKey, k)
				}
			}
			l.grant(w.keys)
			w.granted = true
			close(w.ready)
		} else {
			l.queue = append(l.queue, w)
			for k := range w.keys {
				blocked[k] = struct{}{}
				if l.active[k] == 0 {
					reserved[k] = struct{}{}
				}
			}
		}
	}
}

func (l *KeyLimiter) cancel(w *keyWaiter) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if w.granted {
		l.ungrant(w.keys)
	} else {
		for i, pending := range l.queue {
			if pending == w {
				l.remove(w, i)
				break
			}
		}
	}
	l.drain()
}

func (l *KeyLimiter) ungrant(keys map[data.Key]struct{}) {
	for k := range keys {
		l.active[k]--
		if l.active[k] == 0 {
			delete(l.active, k)
		}
	}
}

func (l *KeyLimiter) release(keys map[data.Key]struct{}) func() {
	var once sync.Once
	return func() {
		once.Do(func() {
			l.mu.Lock()
			defer l.mu.Unlock()
			l.ungrant(keys)
			l.drain()
		})
	}
}
