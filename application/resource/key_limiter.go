package resource

import (
	"context"
	"sync"

	"github.com/Zubrium/core/v3/domain/data"
)

// KeyLimitConfig bounds concurrent operations on a single record and the
// number of distinct active keys. A nil policy at the namespace level disables
// key isolation. Idle keys consume no entries.
type KeyLimitConfig struct {
	MaxPerKey     int
	MaxActiveKeys int
}

// KeyLimiter rejects excess work before it enters the storage pool. A batch
// acquires all its keys atomically, so it cannot hold a subset while waiting.
type KeyLimiter struct {
	mu     sync.Mutex
	config KeyLimitConfig
	active map[data.Key]int
}

func NewKeyLimiter(cfg KeyLimitConfig) (*KeyLimiter, error) {
	if cfg.MaxPerKey < 1 || cfg.MaxPerKey > 65536 || cfg.MaxActiveKeys < 1 || cfg.MaxActiveKeys > 1000000 {
		return nil, ErrInvalid
	}
	return &KeyLimiter{config: cfg, active: make(map[data.Key]int)}, nil
}

func (l *KeyLimiter) Acquire(ctx context.Context, keys ...data.Key) (func(), error) {
	if ctx == nil || len(keys) == 0 || l == nil {
		return nil, ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	unique := make(map[data.Key]struct{}, len(keys))
	for _, k := range keys {
		unique[k] = struct{}{}
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	added := 0
	for k := range unique {
		n := l.active[k]
		if n >= l.config.MaxPerKey {
			return nil, ErrOverloaded
		}
		if n == 0 {
			added++
		}
	}
	if added > l.config.MaxActiveKeys-len(l.active) {
		return nil, ErrOverloaded
	}
	for k := range unique {
		l.active[k]++
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			l.mu.Lock()
			defer l.mu.Unlock()
			for k := range unique {
				l.active[k]--
				if l.active[k] == 0 {
					delete(l.active, k)
				}
			}
		})
	}, nil
}
