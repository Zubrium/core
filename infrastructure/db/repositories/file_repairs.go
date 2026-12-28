package repositories

import (
	"context"
	"errors"

	files "github.com/Zubrium/core/v3/domain/files"
	domain "github.com/Zubrium/core/v3/domain/storage"
	sqldb "github.com/Zubrium/core/v3/infrastructure/db"
	objectinfra "github.com/Zubrium/core/v3/infrastructure/storage"
	"github.com/google/uuid"
)

// FileRepairs reconciles recorded placements under the same object lock as
// deletion. No repair can publish or recreate a file after deletion commits.
type FileRepairs struct {
	Pool     sqldb.Pool
	Replicas *objectinfra.ReplicaWriter
}

// MarkSuspect makes a failed copy eligible for durable repair. Deleted files
// cannot be made live again by a late read report.
func (r FileRepairs) MarkSuspect(ctx context.Context, key, target string) error {
	if r.Pool == nil || !domain.ValidKey(key) || target == "" {
		return files.ErrInvalid
	}
	_, err := r.Pool.Exec(ctx, `UPDATE files.replica_targets SET confirmed=false,generation=generation+1
 WHERE target_id=$1 AND confirmed=true AND object_id IN
 (SELECT id FROM files.objects WHERE object_key=$2 AND state='ready')`, target, key)
	return err
}

type FileRepairRequest struct {
	ID         string
	Generation int64
}

func (r FileRepairs) Pending(ctx context.Context, after string, limit int) ([]FileRepairRequest, error) {
	if r.Pool == nil || r.Replicas == nil || limit < 1 || limit > 10000 {
		return nil, files.ErrInvalid
	}
	rows, err := r.Pool.Query(ctx, `SELECT r.object_id::text,SUM(r.generation) FROM files.replica_targets r
 JOIN files.objects o ON o.id=r.object_id WHERE o.state='ready'
 AND r.object_id::text>$1 AND EXISTS (SELECT 1 FROM files.replica_targets p WHERE p.object_id=r.object_id AND p.confirmed=false)
 GROUP BY r.object_id ORDER BY r.object_id::text LIMIT $2`, after, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []FileRepairRequest
	for rows.Next() {
		var item FileRepairRequest
		if err := rows.Scan(&item.ID, &item.Generation); err != nil {
			return nil, err
		}
		ids = append(ids, item)
	}
	return ids, rows.Err()
}

func (r FileRepairs) Repair(ctx context.Context, value string) error {
	id, err := uuid.Parse(value)
	if err != nil || id == uuid.Nil || r.Pool == nil || r.Replicas == nil {
		return files.ErrInvalid
	}
	obj, err := (Objects{Pool: r.Pool}).Find(ctx, value)
	if errors.Is(err, files.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if obj.BlockManifest == nil || len(obj.ReplicaIDs) == 0 {
		return files.ErrUnavailable
	}
	conn, err := r.Pool.Acquire(ctx)
	if err != nil {
		return err
	}
	if err = sqldb.LockAdvisory(ctx, conn, obj.Key); err != nil {
		conn.Release()
		return err
	}
	defer sqldb.ReleaseAdvisoryLocks(conn, []string{obj.Key})
	var state, key string
	if err = conn.QueryRow(ctx, `SELECT state,object_key::text FROM files.objects WHERE id=$1`, id).Scan(&state, &key); errors.Is(err, sqldb.ErrNoRows) {
		return nil
	} else if err != nil {
		return err
	}
	if state != "ready" || key != obj.Key {
		return nil
	}
	rows, err := conn.Query(ctx, `SELECT target_id FROM files.replica_targets WHERE object_id=$1 AND confirmed=false ORDER BY target_id`, id)
	if err != nil {
		return err
	}
	var pending []string
	for rows.Next() {
		var target string
		if err = rows.Scan(&target); err != nil {
			rows.Close()
			return err
		}
		pending = append(pending, target)
	}
	err = rows.Err()
	rows.Close()
	if err != nil || len(pending) == 0 {
		return err
	}
	confirmed, repairErr := r.Replicas.Repair(ctx, key, *obj.BlockManifest, obj.ReplicaIDs, pending, obj.ContentType)
	if len(confirmed) > 0 {
		tx, err := conn.Begin(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback(context.Background()) }()
		for _, target := range confirmed {
			tag, err := tx.Exec(ctx, `UPDATE files.replica_targets SET confirmed=true WHERE object_id=$1 AND target_id=$2`, id, target)
			if err != nil {
				return err
			}
			if tag.RowsAffected() != 1 {
				return files.ErrUnavailable
			}
		}
		if err = tx.Commit(ctx); err != nil {
			return err
		}
	}
	return repairErr
}
