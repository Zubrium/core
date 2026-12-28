package repositories

import (
	"context"
	"errors"

	"github.com/Zubrium/core/v3/application/resource"
	"github.com/Zubrium/core/v3/domain/coordination"
	sqldb "github.com/Zubrium/core/v3/infrastructure/db"
	"github.com/google/uuid"
)

// GetCoordinatorWorkflowStatus reads no result payload or task graph.
func GetCoordinatorWorkflowStatus(ctx context.Context, pool sqldb.Pool, class string, owner uuid.UUID, epoch int64, id uuid.UUID) (coordination.WorkflowStatus, error) {
	if ctx == nil || pool == nil || !coordinatorTaskClassID.MatchString(class) || owner == uuid.Nil || epoch <= 0 || id == uuid.Nil {
		return coordination.WorkflowStatus{}, ErrCoordinatorInvalid
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		return coordination.WorkflowStatus{}, err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err = verifyCoordinatorInstance(ctx, tx, owner, epoch); err != nil {
		return coordination.WorkflowStatus{}, err
	}
	var status coordination.WorkflowStatus
	var cancelled bool
	var reason *string
	err = tx.QueryRow(ctx, `SELECT workflow_id,state,updated_at,cancel_requested,termination_reason FROM coordination.workflows
        WHERE owner_class_id=$1 AND workflow_id=$2`, class, id).Scan(&status.ID, &status.State, &status.UpdatedAt, &cancelled, &reason)
	if errors.Is(err, sqldb.ErrNoRows) {
		return coordination.WorkflowStatus{}, ErrTaskMissing
	}
	if err != nil {
		return coordination.WorkflowStatus{}, err
	}
	var mainPending, mainFailed, cleanupPending, cleanupRunning, cleanupFailed, cleanupTotal int
	err = tx.QueryRow(ctx, `SELECT count(*),
        COALESCE(sum(CASE WHEN state NOT IN ('queued','running') THEN 1 ELSE 0 END),0),
        COALESCE(sum(CASE WHEN NOT is_cleanup AND state IN ('queued','running') THEN 1 ELSE 0 END),0),
        COALESCE(sum(CASE WHEN NOT is_cleanup AND state IN ('failed','cancelled','skipped') THEN 1 ELSE 0 END),0),
        COALESCE(sum(CASE WHEN is_cleanup AND state='queued' THEN 1 ELSE 0 END),0),
        COALESCE(sum(CASE WHEN is_cleanup AND state='running' THEN 1 ELSE 0 END),0),
        COALESCE(sum(CASE WHEN is_cleanup AND state IN ('failed','cancelled','skipped') THEN 1 ELSE 0 END),0),
        COALESCE(sum(CASE WHEN is_cleanup THEN 1 ELSE 0 END),0)
        FROM coordination.tasks WHERE workflow_id=$1`, id).Scan(&status.Progress.Total, &status.Progress.Completed,
		&mainPending, &mainFailed, &cleanupPending, &cleanupRunning, &cleanupFailed, &cleanupTotal)
	if err != nil {
		return coordination.WorkflowStatus{}, err
	}
	switch {
	case mainPending > 0:
		status.Outcome = "pending"
	case reason != nil && *reason == "expired":
		status.Outcome = "expired"
	case reason != nil && *reason == "superseded":
		status.Outcome = "superseded"
	case cancelled:
		status.Outcome = "cancelled"
	case mainFailed > 0:
		status.Outcome = "failed"
	default:
		status.Outcome = "succeeded"
	}
	switch {
	case cleanupTotal == 0:
		status.Cleanup = "not-required"
	case cleanupFailed > 0:
		status.Cleanup = "failed"
	case cleanupRunning > 0:
		status.Cleanup = "running"
	case cleanupPending > 0:
		status.Cleanup = "pending"
	default:
		status.Cleanup = "succeeded"
	}
	if err = tx.Commit(ctx); err != nil {
		return coordination.WorkflowStatus{}, err
	}
	return status, nil
}

func (s *CoordinatorStore) GetWorkflowStatus(ctx context.Context, class string, owner uuid.UUID, epoch int64, id uuid.UUID) (coordination.WorkflowStatus, error) {
	status, err := GetCoordinatorWorkflowStatus(resource.WithClass(ctx, resource.Interactive), s.Pool, class, owner, epoch, id)
	return status, coordinatorStoreError(err)
}

// GetWorkflowState performs a fenced, owner-scoped poll without loading
// results or aggregating tasks. A terminal caller can then request full status.
func (s CoordinatorStore) GetWorkflowState(ctx context.Context, class string, owner uuid.UUID, epoch int64, id uuid.UUID) (string, error) {
	if ctx == nil || s.Pool == nil || !coordinatorTaskClassID.MatchString(class) || owner == uuid.Nil || epoch <= 0 || id == uuid.Nil {
		return "", ErrCoordinatorInvalid
	}
	var state string
	err := s.Pool.QueryRow(resource.WithClass(ctx, resource.Interactive), `SELECT state FROM coordination.workflows
 WHERE owner_class_id=$1 AND workflow_id=$2 AND EXISTS(
 SELECT 1 FROM coordination.instances i JOIN coordination.runtime r ON r.singleton=true AND r.epoch=i.config_epoch
 WHERE i.instance_id=$3 AND i.config_epoch=$4 AND i.lease_until>clock_timestamp())`, class, id, owner, epoch).Scan(&state)
	if errors.Is(err, sqldb.ErrNoRows) {
		if err = verifyCoordinatorInstance(ctx, s.Pool, owner, epoch); err != nil {
			return "", coordinatorStoreError(err)
		}
		return "", ErrTaskMissing
	}
	return state, coordinatorStoreError(err)
}
