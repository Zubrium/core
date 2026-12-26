package bootstrap

import (
	appcoord "github.com/Zubrium/core/v2/application/coordination"
	"github.com/Zubrium/core/v2/domain/telemetry"
	"github.com/Zubrium/core/v2/infrastructure/db"
	"github.com/Zubrium/core/v2/infrastructure/db/repositories"
	"github.com/Zubrium/core/v2/presentation/config"
)

func NewCoordinator(database db.Pool, cfg config.CoordinatorRuntimeConfig, observer telemetry.Observer) (*appcoord.Service, error) {
	store := repositories.CoordinatorStore{Pool: database}
	return appcoord.NewService(appcoord.ServiceConfig{
		Store: store, Fingerprint: cfg.Fingerprint, Telemetry: observer,
		InstanceLease: cfg.InstanceLease, HeartbeatInterval: cfg.HeartbeatInterval,
		RetryBase: cfg.RetryBase, RetryMaximum: cfg.RetryMaximum,
		MaxAttempts: cfg.MaxAttempts, MaxWorkflowTasks: cfg.MaxWorkflowTasks,
		MaxChildrenPerTask: cfg.MaxChildrenPerTask, WorkflowRetention: cfg.WorkflowRetention,
		TaskClasses: cfg.TaskClasses, Pools: cfg.Pools,
	})
}
