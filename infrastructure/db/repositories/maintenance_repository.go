package repositories

import (
	"context"
	"time"

	"github.com/Zubrium/core/v3/domain/maintenance"
	sqldb "github.com/Zubrium/core/v3/infrastructure/db"
	objectinfra "github.com/Zubrium/core/v3/infrastructure/storage"
)

type MaintenanceRepository struct {
	Replicas *objectinfra.ReplicaWriter
	Pool     sqldb.Pool
	Store    ObjectWriter
}

func (r MaintenanceRepository) RecoverPending(ctx context.Context, before time.Time, limit int) error {
	return RecoverPendingWithReplicas(ctx, r.Pool, r.Store, r.Replicas, before, limit)
}

func (r MaintenanceRepository) PruneWorkflows(ctx context.Context, limit int) (int64, error) {
	return PruneCoordinatorWorkflows(ctx, r.Pool, limit)
}

func (r MaintenanceRepository) PruneSessions(ctx context.Context, before time.Time, limit int) (int64, error) {
	return PruneSessions(ctx, r.Pool, before, limit)
}

var _ maintenance.Repository = MaintenanceRepository{}
