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
	err = tx.QueryRow(ctx, `SELECT workflow_id,state,updated_at FROM coordination.workflows
        WHERE owner_class_id=$1 AND workflow_id=$2`, class, id).Scan(&status.ID, &status.State, &status.UpdatedAt)
	if errors.Is(err, sqldb.ErrNoRows) {
		return coordination.WorkflowStatus{}, ErrTaskMissing
	}
	if err != nil {
		return coordination.WorkflowStatus{}, err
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
