package handlers

import (
	"context"

	"errors"
	"time"

	"github.com/Zubrium/core/v3/application/balancing"
	appcoord "github.com/Zubrium/core/v3/application/coordination"
	corecoord "github.com/Zubrium/core/v3/domain/coordination"
	"github.com/Zubrium/core/v3/domain/topology"
	"github.com/Zubrium/core/v3/infrastructure/db/repositories"
)

func (r *Runtime) shouldCancelAutomatic(ctx context.Context, m topology.Migration) (bool, error) {
	if r.autoBalance == nil || r.shardManager == nil {
		return true, nil
	}
	for _, scope := range r.autoBalance.Scopes {
		if scope.Module == m.Module && scope.Namespace == m.Namespace {
			cancel, err := (balancing.Controller{Measurements: r.autoBalance.Measurements, Catalog: repositories.PlacementCatalog{Pool: r.database}, Inventory: r.shardManager, Now: time.Now}).ShouldCancel(ctx, scope, m)
			if err != nil && ctx.Err() == nil {
				r.report(err)
				// Stop copying while measurements are unavailable. Cancellation
				// still resolves the physical fence race before cleanup.
				return true, nil
			}
			return cancel, err
		}
	}
	return true, nil
}

type balanceSubmitter struct {
	runtime *Runtime
	client  *WorkflowClient
}

func (s balanceSubmitter) SubmitMigration(ctx context.Context, m topology.Migration, observed []string) error {
	if s.runtime == nil || s.runtime.migrationStorage == nil || s.client == nil ||
		s.runtime.migrationStorage.Shards.Get(m.Source) == nil || s.runtime.migrationStorage.Shards.Get(m.Target) == nil || !m.Valid() {
		return ErrCoordinatorInvalid
	}
	static, err := s.runtime.shardManager.StaticShardIDs()
	if err != nil {
		return err
	}
	_, err = appcoord.StartPartition(ctx, s.client, m, "balance-"+m.ID, "core.balance", true, &corecoord.ShardInventory{Static: static, Observed: observed})
	return err
}

// startAutoBalance is called only after worker activation. A single loop per
// runtime submits durable, idempotent migrations. Other runtimes may submit
// the same decision safely; the catalog and migration fence arbitrate it.
func (r *Runtime) startAutoBalance(service *appcoord.Service) error {
	r.coordinatorMu.Lock()
	defer r.coordinatorMu.Unlock()
	if r.coordinatorStopping || r.coordinator != service {
		return appcoord.ErrInstanceNotReady
	}
	if r.autoBalance == nil {
		return nil
	}
	if r.balanceCancel != nil || r.migrationStorage == nil || r.shardManager == nil {
		return ErrCoordinatorInvalid
	}
	client, err := service.NewWorkflowClient(appcoord.PartitionTaskClass)
	if err != nil {
		return err
	}
	cfg := *r.autoBalance
	scopes := append([]balancing.Scope(nil), cfg.Scopes...)
	controller := balancing.Controller{Measurements: cfg.Measurements, Inventory: r.shardManager, Now: time.Now,
		Catalog: repositories.PlacementCatalog{Pool: r.database}, Submitter: balanceSubmitter{runtime: r, client: client}}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	r.balanceCancel, r.balanceDone = cancel, done
	go func() {
		defer close(done)
		ticker := time.NewTicker(cfg.Interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if r.shardManager == nil {
					continue
				}
				enabled, checkErr := r.shardManager.Balancing(ctx)
				if checkErr != nil {
					if ctx.Err() == nil {
						r.report(checkErr)
					}
					continue
				}
				if !enabled {
					continue
				}
				provisioned := false
				for _, scope := range scopes {
					move, err := controller.Tick(ctx, scope)
					if err != nil {
						if !errors.Is(err, context.Canceled) {
							r.report(err)
						}
						continue
					}
					if move != nil || !r.autoSQLite || provisioned || r.shardManager == nil {
						continue
					}
					decision, err := controller.AssessSQLiteCapacity(ctx, scope)
					if err != nil {
						if !errors.Is(err, context.Canceled) {
							r.report(err)
						}
						continue
					}
					if decision.Needed {
						provisionCtx, cancel := context.WithDeadline(ctx, decision.ValidUntil)
						_, err = r.shardManager.ProvisionSQLite(provisionCtx, decision.Inventory)
						cancel()
						if err != nil {
							r.report(err)
						}
						provisioned = true
					}
				}
			}
		}
	}()
	return nil
}
