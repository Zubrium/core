package repositories

import (
	"context"
	"database/sql"
	"errors"

	"github.com/Zubrium/core/v3/domain/coordination"
	sqldb "github.com/Zubrium/core/v3/infrastructure/db"
	"github.com/google/uuid"
)

var _ coordination.TaskAddressRepository = CoordinatorStore{}

// The parent and children commit atomically. Use a single statement snapshot
// to enforce ownership, current epoch and live lease even across failover.
const childAddressGuard = `
 JOIN coordination.workflows w ON w.workflow_id=p.workflow_id
 WHERE w.owner_class_id=$1 AND w.config_epoch=$2
 AND EXISTS(SELECT 1 FROM coordination.instances i JOIN coordination.runtime r
 ON r.singleton=true AND r.epoch=i.config_epoch
 WHERE i.instance_id=$3 AND i.config_epoch=$2 AND i.lease_until>clock_timestamp())
 AND p.workflow_id=$4 AND p.task_id=$5 AND p.state='succeeded'`

const resolveChildSQL = `SELECT t.task_id FROM coordination.tasks p
 JOIN coordination.tasks t ON t.workflow_id=p.workflow_id AND t.parent_task_id=p.task_id` + childAddressGuard + ` AND t.emission_key=$6`

func (s CoordinatorStore) validAddress(ctx context.Context, class string, instance uuid.UUID, epoch int64, workflow, parent uuid.UUID) bool {
	return s.valid() && ctx != nil && coordinatorTaskClassID.MatchString(class) && instance != uuid.Nil && epoch > 0 && workflow != uuid.Nil && parent != uuid.Nil
}

func (s CoordinatorStore) ResolveTaskID(ctx context.Context, class string, instance uuid.UUID, epoch int64, workflow, parent uuid.UUID, key string) (uuid.UUID, error) {
	if !s.validAddress(ctx, class, instance, epoch, workflow, parent) || !validCoordinatorIdempotencyKey(key) {
		return uuid.Nil, ErrCoordinatorInvalid
	}
	var id uuid.UUID
	err := s.Pool.QueryRow(ctx, resolveChildSQL, class, epoch, instance, workflow, parent, key).Scan(&id)
	if errors.Is(err, sqldb.ErrNoRows) {
		return uuid.Nil, ErrTaskMissing
	}
	if err != nil {
		return uuid.Nil, coordinatorStoreError(err)
	}
	return id, nil
}

func (s CoordinatorStore) ChildTaskIDs(ctx context.Context, class string, instance uuid.UUID, epoch int64, workflow, parent uuid.UUID) (map[string]uuid.UUID, error) {
	if !s.validAddress(ctx, class, instance, epoch, workflow, parent) {
		return nil, ErrCoordinatorInvalid
	}
	rows, err := s.Pool.Query(ctx, `SELECT t.emission_key,t.task_id FROM coordination.tasks p
 LEFT JOIN coordination.tasks t ON t.workflow_id=p.workflow_id AND t.parent_task_id=p.task_id`+childAddressGuard, class, epoch, instance, workflow, parent)
	if err != nil {
		return nil, coordinatorStoreError(err)
	}
	defer rows.Close()
	var ids map[string]uuid.UUID
	for rows.Next() {
		var key sql.NullString
		var id uuid.NullUUID
		if err = rows.Scan(&key, &id); err != nil {
			return nil, err
		}
		if ids == nil {
			ids = make(map[string]uuid.UUID)
		}
		if !key.Valid && !id.Valid {
			continue
		}
		if !key.Valid || !id.Valid || id.UUID == uuid.Nil || len(ids) >= maxCoordinatorChildrenPerTask {
			return nil, ErrCoordinatorInvalid
		}
		ids[key.String] = id.UUID
	}
	if err = rows.Err(); err != nil {
		return nil, coordinatorStoreError(err)
	}
	if ids == nil {
		return nil, ErrTaskMissing
	}
	return ids, nil
}
