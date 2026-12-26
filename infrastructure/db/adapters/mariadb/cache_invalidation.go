package mariadb

import (
	"context"
	"time"
)

// MariaDB checks authoritative epochs on access. Periodic invalidation
// bounds retention of stale local entries between reads.
func WatchCacheInvalidations(ctx context.Context, window time.Duration, reset func()) {
	reset()
	ticker := time.NewTicker(window)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			reset()
		}
	}
}
