package handlers

import (
	"context"
	"errors"
	"fmt"
	appcoord "github.com/Zubrium/core/v3/application/coordination"
	"github.com/Zubrium/core/v3/infrastructure/db/repositories"
	"time"

	"github.com/Zubrium/core/v3/application/resource"
	hostconfig "github.com/Zubrium/core/v3/presentation/lib/config"
)

func (r *Runtime) Errors() <-chan error { return r.errors }

func (r *Runtime) maintain(ctx context.Context, cfg hostconfig.RuntimeConfig) {
	defer close(r.done)
	ticker := time.NewTicker(cfg.MaintenanceInterval)
	defer ticker.Stop()
	var repairCursor string
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			r.sessions.Prune(now)
			if r.fileRepairs != nil {
				service := r.coordinatorService()
				if service != nil && service.Ready() {
					op, stop := context.WithTimeout(ctx, cfg.MaintenanceTimeout)
					client, err := service.NewWorkflowClient(appcoord.FileRepairTaskClass)
					if err == nil {
						var ids []repositories.FileRepairRequest
						ids, err = r.fileRepairs.Pending(op, repairCursor, r.fileRepairWorker.ScanBatchSize)
						if err == nil {
							if len(ids) == 0 {
								repairCursor = ""
							} else {
								for _, id := range ids {
									if err = appcoord.ScheduleFileRepair(op, client, id.ID, id.Generation, r.fileRepairWorker.RetryAfter); err != nil {
										break
									}
									repairCursor = id.ID
								}
							}
						}
					}
					stop()
					if err != nil && ctx.Err() == nil {
						r.report(fmt.Errorf("schedule file repair: %w", err))
					}
				}
			}
			operation, cancel := context.WithTimeout(ctx, cfg.MaintenanceTimeout)
			err := r.maintenance.Run(resource.WithClass(operation, resource.Background), now)
			cancel()
			if err != nil && ctx.Err() == nil {
				r.report(fmt.Errorf("core maintenance: %w", err))
			}
		}
	}
}

// listenInvalidations batches database notifications inside the configured
// hard window. Overflow, reconnect and shutdown clear all local caches so a
// missed notification can never leave a stale authorization usable.
func (r *Runtime) listenInvalidations(ctx context.Context, batchSize int, batchWindow time.Duration) {
	defer close(r.notifyDone)
	if batchSize <= 0 || batchWindow <= 0 {
		r.report(errors.New("invalid core cache invalidation batch bounds"))
		return
	}
	payloads := make(chan string, batchSize*2)
	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		deliver := func(payload string) {
			select {
			case payloads <- payload:
			default:
				r.files.InvalidateAll()
			}
		}
		if r.watch == nil {
			r.report(errors.New("Core cache invalidation source is unavailable"))
			return
		}
		r.watch(ctx, r.files.InvalidateAll, deliver, r.report)
	}()

	timer := time.NewTimer(batchWindow)
	if !timer.Stop() {
		<-timer.C
	}
	defer timer.Stop()
	batch := make([]string, 0, batchSize)
	flush := func() {
		if len(batch) == 0 {
			return
		}
		if r.cacheStore != nil {
			r.cacheStore.NotifyBatch(batch)
		} else {
			for _, id := range batch {
				r.files.InvalidateCache(id)
			}
		}
		batch = batch[:0]
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(batchWindow)
	}

	for {
		select {
		case payload := <-payloads:
			batch = append(batch, payload)
			if len(batch) >= batchSize {
				flush()
			}
		case <-timer.C:
			flush()
		case <-watchDone:
			flush()
			return
		case <-ctx.Done():
			flush()
			return
		}
	}
}

func (r *Runtime) report(err error) {
	if r == nil || r.errors == nil || err == nil {
		return
	}
	select {
	case r.errors <- err:
	default:
	}
}
