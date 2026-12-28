package data

import (
	"context"
	"sync"
	"time"

	"github.com/Zubrium/core/v3/application/resource"
	data "github.com/Zubrium/core/v3/domain/data"
)

// ReadCoalescingConfig bounds concurrent compatible read-your-writes requests.
// Strong reads are never joined because another process may commit a write
// between the first read and a later caller's arrival.
type ReadCoalescingConfig struct {
	MaxKeys, MaxWaiters int
	Timeout             time.Duration
}

type readFlightKey struct {
	Key    data.Key
	Policy data.ReadPolicy
}
type readFlight struct {
	done      chan struct{}
	cancel    context.CancelFunc
	waiters   int
	abandoned bool
	record    data.Record
	err       error
}
type readCoalescer struct {
	mu      sync.Mutex
	cfg     ReadCoalescingConfig
	flights map[readFlightKey]*readFlight
}

func newReadCoalescer(cfg ReadCoalescingConfig) (*readCoalescer, error) {
	if cfg.MaxKeys < 1 || cfg.MaxKeys > 65536 || cfg.MaxWaiters < 1 || cfg.MaxWaiters > 65536 || cfg.Timeout <= 0 || cfg.Timeout > time.Minute {
		return nil, ErrModuleDataInvalid
	}
	return &readCoalescer{cfg: cfg, flights: make(map[readFlightKey]*readFlight)}, nil
}

// Each caller cancels independently. The underlying read is cancelled when
// no callers remain or the configured timeout expires. A flight occupies its
// slot until the storage call returns, even if all callers have cancelled.
func (c *readCoalescer) read(ctx context.Context, key readFlightKey, load func(context.Context) (data.Record, error)) (data.Record, error) {
	if ctx == nil || key.Policy.Mode != data.ReadYourWrites || !key.Policy.Valid() {
		return data.Record{}, ErrModuleDataInvalid
	}
	if err := ctx.Err(); err != nil {
		return data.Record{}, err
	}
	c.mu.Lock()
	f := c.flights[key]
	if f != nil && f.abandoned {
		c.mu.Unlock()
		return data.Record{}, resource.ErrOverloaded
	}
	if f == nil {
		if len(c.flights) >= c.cfg.MaxKeys {
			c.mu.Unlock()
			return data.Record{}, resource.ErrOverloaded
		}
		work, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.cfg.Timeout)
		f = &readFlight{done: make(chan struct{}), cancel: cancel}
		c.flights[key] = f
		go func(f *readFlight) {
			record, err := load(work)
			c.mu.Lock()
			f.record, f.err = cloneReadRecord(record), err
			delete(c.flights, key)
			close(f.done)
			c.mu.Unlock()
			cancel()
		}(f)
	}
	if f.waiters >= c.cfg.MaxWaiters {
		c.mu.Unlock()
		return data.Record{}, resource.ErrOverloaded
	}
	f.waiters++
	c.mu.Unlock()
	select {
	case <-ctx.Done():
		c.mu.Lock()
		f.waiters--
		if f.waiters == 0 {
			f.abandoned = true
			f.cancel()
		}
		c.mu.Unlock()
		return data.Record{}, ctx.Err()
	case <-f.done:
		if err := ctx.Err(); err != nil {
			return data.Record{}, err
		}
		return cloneReadRecord(f.record), f.err
	}
}
func cloneReadRecord(r data.Record) data.Record {
	r.Payload = append([]byte(nil), r.Payload...)
	r.IndexData = append([]byte(nil), r.IndexData...)
	if r.ExpiresAt != nil {
		t := *r.ExpiresAt
		r.ExpiresAt = &t
	}
	return r
}
