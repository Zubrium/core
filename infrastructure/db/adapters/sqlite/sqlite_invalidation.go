package sqlite

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

type invalidationBus struct {
	mu          sync.Mutex
	nextID      uint64
	subscribers map[uint64]chan string
}

func (d *SQLiteDatabase) SubscribeInvalidations(ctx context.Context, buffer int) (<-chan string, func(), error) {
	if d == nil || ctx == nil || buffer < 1 {
		return nil, nil, errors.New("invalid SQLite invalidation subscription")
	}
	channel := make(chan string, buffer)
	d.bus.mu.Lock()
	if d.bus.subscribers == nil {
		d.bus.subscribers = make(map[uint64]chan string)
	}
	d.bus.nextID++
	id := d.bus.nextID
	d.bus.subscribers[id] = channel
	d.bus.mu.Unlock()
	var once sync.Once
	done := make(chan struct{})
	cancel := func() {
		once.Do(func() {
			close(done)
			d.bus.mu.Lock()
			if ch, ok := d.bus.subscribers[id]; ok {
				delete(d.bus.subscribers, id)
				close(ch)
			}
			d.bus.mu.Unlock()
		})
	}
	go func() {
		select {
		case <-ctx.Done():
			cancel()
		case <-done:
		}
	}()
	return channel, cancel, nil
}

func (d *SQLiteDatabase) publish(payloads []string) {
	if d == nil {
		return
	}
	d.bus.mu.Lock()
	defer d.bus.mu.Unlock()
	for _, payload := range payloads {
		for _, channel := range d.bus.subscribers {
			select {
			case channel <- payload:
			default:
				// A subscriber can drain the channel after a length check.
				// Receive non-blockingly while replacing pending entries with a full clear.
			drain:
				for {
					select {
					case <-channel:
					default:
						break drain
					}
				}
				channel <- "*"
			}
		}
	}
}

func (d *SQLiteDatabase) WatchCacheInvalidations(ctx context.Context, buffer int, reset func(), deliver func(string), report func(error)) {
	reset()
	invalidations, cancel, err := d.SubscribeInvalidations(ctx, buffer)
	if err != nil {
		report(fmt.Errorf("subscribe to SQLite cache invalidations: %w", err))
		return
	}
	defer cancel()
	for {
		select {
		case payload, ok := <-invalidations:
			if !ok {
				return
			}
			deliver(payload)
		case <-ctx.Done():
			return
		}
	}
}
