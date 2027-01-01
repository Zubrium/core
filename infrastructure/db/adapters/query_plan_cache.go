package adapters

import "sync"

// QueryPlanCache bounds retained SQL templates. Values must be immutable and
// must never contain bound arguments. Oversized queries are compiled normally.
type QueryPlanCache[T any] struct {
	mu    sync.Mutex
	plans map[string]T
	keys  []string
	next  int
}

const queryPlanEntries = 256
const queryPlanMaxKeyBytes = 8192

func (c *QueryPlanCache[T]) Get(query string) (T, bool) {
	var zero T
	if len(query) > queryPlanMaxKeyBytes {
		return zero, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	value, ok := c.plans[query]
	return value, ok
}

func (c *QueryPlanCache[T]) Put(query string, value T) {
	if len(query) > queryPlanMaxKeyBytes {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.plans == nil {
		c.plans = make(map[string]T)
	}
	if _, ok := c.plans[query]; ok {
		return
	}
	if len(c.keys) < queryPlanEntries {
		c.keys = append(c.keys, query)
	} else {
		delete(c.plans, c.keys[c.next])
		c.keys[c.next] = query
		c.next = (c.next + 1) % queryPlanEntries
	}
	c.plans[query] = value
}
