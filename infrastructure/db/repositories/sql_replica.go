package repositories

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/Zubrium/core/v3/application/readrouting"
	"github.com/Zubrium/core/v3/domain/data"
	"github.com/Zubrium/core/v3/infrastructure/db"
)

// SQLReplica owns a lazily opened, verified replica pool. Its role is checked
// in the same statement as the data read.
type SQLReplica struct {
	Dialect string
	Timeout time.Duration
	Open    func(context.Context) (db.Pool, error)
	mu      sync.Mutex
	pool    db.Pool
	closed  bool
}

func (r *SQLReplica) get(ctx context.Context) (db.Pool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed || r.Open == nil {
		return nil, readrouting.ErrPolicy
	}
	if r.pool == nil {
		p, err := r.Open(ctx)
		if err != nil {
			return nil, err
		}
		if p == nil {
			return nil, readrouting.ErrPolicy
		}
		r.pool = p
	}
	return r.pool, nil
}
func (r *SQLReplica) Read(ctx context.Context, module string, k data.Key) (data.Record, readrouting.Proof, error) {
	var record data.Record
	var proof readrouting.Proof
	if ctx == nil || r.Timeout <= 0 || !validModuleDataKey(module, k) {
		return record, proof, data.ErrInvalid
	}
	child, cancel := context.WithTimeout(ctx, r.Timeout)
	defer cancel()
	p, err := r.get(child)
	if err != nil {
		return record, proof, err
	}
	conn, err := p.Acquire(child)
	if err != nil {
		return record, proof, err
	}
	defer conn.Release()
	var query string
	switch r.Dialect {
	case "postgres":
		// Probe before the data statement on the same connection. A replay
		// timestamp observed after the statement snapshot could overstate it.
		var recovering bool
		var replay *time.Time
		if err = conn.QueryRow(child, "SELECT pg_is_in_recovery(),pg_last_xact_replay_timestamp()").Scan(&recovering, &replay); err != nil || !recovering {
			return data.Record{}, proof, readrouting.ErrPolicy
		}
		if replay != nil {
			proof.SnapshotTime = *replay
		}
		query = `SELECT payload,payload_version,index_data,revision,expires_at,created_at,updated_at,
         pg_is_in_recovery() FROM data.records WHERE engine_id=$1 AND namespace=$2 AND scope_type=$3 AND scope_id=$4 AND record_key=$5
         AND (expires_at IS NULL OR expires_at>now())`
	case "mariadb":
		query = `SELECT payload,payload_version,index_data,revision,expires_at,created_at,updated_at,
         @@global.read_only FROM data.records WHERE engine_id=$1 AND namespace=$2 AND scope_type=$3 AND scope_id=$4 AND record_key=$5
         AND (expires_at IS NULL OR expires_at>now())`
	default:
		return record, proof, readrouting.ErrPolicy
	}
	var replica bool
	dest := []any{&record.Payload, &record.PayloadVersion, &record.IndexData, &record.Revision, &record.ExpiresAt, &record.CreatedAt, &record.UpdatedAt, &replica}
	err = conn.QueryRow(child, query, module, k.Namespace, k.ScopeType, k.ScopeID, k.RecordKey).Scan(dest...)
	if errors.Is(err, db.ErrNoRows) {
		return data.Record{}, proof, data.ErrNotFound
	}
	if err != nil {
		return data.Record{}, proof, err
	}
	if !replica {
		return data.Record{}, proof, readrouting.ErrPolicy
	}
	return record, proof, nil
}
func (r *SQLReplica) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil
	}
	r.closed = true
	if r.pool != nil {
		return r.pool.Close()
	}
	return nil
}

var _ readrouting.Replica = (*SQLReplica)(nil)
