//go:build core_load_harness && core_test_sources

package timing

import (
	"database/sql"
	"sync/atomic"

	"github.com/jackc/pgx/v5/pgxpool"
)

// One runtime per fixture process. Replace the sample source on restart.
type source struct {
	db *sql.DB
	pg *pgxpool.Pool
}

var current atomic.Pointer[source]

func Track(db *sql.DB, pg *pgxpool.Pool) {
	current.Store(&source{db, pg})
}

func Pool() map[string]int64 {
	p := current.Load()
	if p == nil {
		return nil
	}
	stats := p.db.Stats()
	result := map[string]int64{"sql_wait_count": stats.WaitCount, "sql_wait_ns": stats.WaitDuration.Nanoseconds(), "sql_open": int64(stats.OpenConnections), "sql_in_use": int64(stats.InUse)}
	if p.pg != nil {
		s := p.pg.Stat()
		result["pg_empty_acquires"] = s.EmptyAcquireCount()
		result["pg_acquires"] = s.AcquireCount()
		result["pg_acquire_ns"] = s.AcquireDuration().Nanoseconds()
		result["pg_canceled_acquires"] = s.CanceledAcquireCount()
	}
	return result
}
