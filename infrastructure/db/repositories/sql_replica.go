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
	// Open must honor cancellation and return ownership of any non-nil pool,
	// including when it also returns an error.
	Open      func(context.Context) (db.Pool, error)
	mu        sync.Mutex
	pool      db.Pool
	opening   *replicaOpening
	closed    bool
	closeDone chan struct{}
	closeErr  error
}

type replicaOpening struct {
	done     chan struct{}
	cancel   context.CancelFunc
	err      error // published by closing done
	closeErr error // published by closing done
}

func (r *SQLReplica) get(ctx context.Context) (db.Pool, error) {
	if r == nil || ctx == nil {
		return nil, readrouting.ErrPolicy
	}
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		r.mu.Lock()
		if r.closed || r.Open == nil {
			r.mu.Unlock()
			return nil, readrouting.ErrPolicy
		}
		if r.pool != nil {
			p := r.pool
			r.mu.Unlock()
			return p, nil
		}
		if pending := r.opening; pending != nil {
			r.mu.Unlock()
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-pending.done:
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				if pending.err != nil {
					return nil, pending.err
				}
				continue
			}
		}
		open := r.Open
		openCtx, cancel := context.WithCancel(ctx)
		pending := &replicaOpening{done: make(chan struct{}), cancel: cancel}
		r.opening = pending
		r.mu.Unlock()

		p, err := open(openCtx)
		if err == nil {
			err = openCtx.Err()
		}
		cancel()
		r.mu.Lock()
		if r.closed {
			err = readrouting.ErrPolicy
		} else if err == nil && ctx.Err() != nil {
			err = ctx.Err()
		} else if err == nil && p == nil {
			err = readrouting.ErrPolicy
		}
		if err == nil {
			r.pool = p
		} else if p != nil {
			// Close a partially opened pool before notifying waiters or shutdown.
			r.mu.Unlock()
			pending.closeErr = p.Close()
			r.mu.Lock()
		}
		pending.err = err
		r.opening = nil
		close(pending.done)
		r.mu.Unlock()
		if err != nil {
			return nil, err
		}
		return p, nil
	}
}
func (r *SQLReplica) Read(ctx context.Context, module string, k data.Key) (data.Record, readrouting.Proof, error) {
	var record data.Record
	var proof readrouting.Proof
	if r == nil || ctx == nil || r.Timeout <= 0 || !validModuleDataKey(module, k) {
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
	if r == nil {
		return nil
	}
	r.mu.Lock()
	if r.closed {
		done := r.closeDone
		r.mu.Unlock()
		<-done
		return r.closeErr
	}
	r.closed = true
	r.closeDone = make(chan struct{})
	pending := r.opening
	if pending != nil {
		pending.cancel()
	}
	p := r.pool
	r.pool = nil
	r.mu.Unlock()
	var err error
	if pending != nil {
		<-pending.done
		err = pending.closeErr
	}
	if p != nil {
		err = errors.Join(err, p.Close())
	}
	r.mu.Lock()
	r.closeErr = err
	close(r.closeDone)
	r.mu.Unlock()
	return err
}

var _ readrouting.Replica = (*SQLReplica)(nil)
