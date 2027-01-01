package handlers

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"

	appcoord "github.com/Zubrium/core/v3/application/coordination"
	corecoord "github.com/Zubrium/core/v3/domain/coordination"
	"github.com/Zubrium/core/v3/domain/telemetry"
	"github.com/Zubrium/core/v3/presentation/lib/bootstrap"
	hostconfig "github.com/Zubrium/core/v3/presentation/lib/config"
)

var (
	ErrCoordinatorConflict   = corecoord.ErrConflict
	ErrCoordinatorLeaseLost  = corecoord.ErrLeaseLost
	ErrCoordinatorConfigDiff = corecoord.ErrConfigDiff
	ErrTaskMissing           = corecoord.ErrTaskMissing
	ErrTaskNotOwned          = corecoord.ErrTaskNotOwned
	ErrCoordinatorStale      = corecoord.ErrStale
	ErrCoordinatorInvalid    = corecoord.ErrInvalid
	ErrCoordinatorLimit      = corecoord.ErrLimit
	ErrExecutorUnavailable   = corecoord.ErrExecutorUnavailable
)

type WorkflowRequest = corecoord.WorkflowRequest
type WorkflowStartRequest = appcoord.WorkflowStartRequest
type WorkflowReceipt = appcoord.WorkflowReceipt
type WorkflowClient = appcoord.WorkflowClient
type WorkflowControl = appcoord.WorkflowControl
type TaskResult = corecoord.TaskResult
type TaskPoolConfig = appcoord.TaskPoolConfig

// StartCoordinator is called once during Core startup after component
// descriptors are registered. The returned repository remains private to
// Core; callers receive only scoped workflow or administrative capabilities.
func (r *Runtime) startCoordinator(ctx context.Context, cfg hostconfig.CoordinatorRuntimeConfig) (result error) {
	if r != nil && r.telemetry != nil && ctx != nil {
		traced, span := r.telemetry.Start(ctx, telemetry.CoordinatorStart)
		if traced != nil {
			ctx = traced
		}
		if span != nil {
			defer func() {
				outcome := telemetry.Success
				if result != nil {
					outcome = telemetry.Failed
				}
				span.End(outcome)
			}()
		}
	}
	if err := r.valid(); err != nil {
		return err
	}
	if ctx == nil || cfg.ShutdownTimeout <= 0 || r.registry == nil {
		return ErrCoordinatorInvalid
	}
	if err := r.registry.Lookup("coordinator"); err != nil {
		return ErrCoordinatorInvalid
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	r.coordinatorMu.Lock()
	if r.coordinator != nil || r.coordinatorStarting {
		r.coordinatorMu.Unlock()
		return ErrCoordinatorInvalid
	}
	r.coordinatorStarting = true
	r.coordinatorStopping = false
	r.coordinatorMu.Unlock()

	admissions := make(map[string]corecoord.AdmissionPolicy, len(cfg.Admissions)+2)
	for k, v := range cfg.Admissions {
		admissions[k] = v
	}
	cfg.Admissions = admissions
	// Core maintenance submits immediately available work.
	if (r.fileRepairs != nil || r.migrationStorage != nil) &&
		(!cfg.CoreAdmission.ConfigValid() || cfg.CoreAdmission.Mode == corecoord.Scheduled || cfg.CoreAdmission.Freshness.Mode != corecoord.KeepUntilComplete) {
		r.coordinatorMu.Lock()
		r.coordinatorStarting = false
		r.coordinatorMu.Unlock()
		return ErrCoordinatorInvalid
	}
	if r.fileRepairs != nil {
		invalid := false
		for _, class := range cfg.TaskClasses {
			if class == appcoord.FileRepairTaskClass {
				invalid = true
			}
		}
		for _, pool := range cfg.Pools {
			if pool.ClassID == appcoord.FileRepairTaskClass {
				invalid = true
			}
		}
		fingerprint, err := hex.DecodeString(cfg.Fingerprint)
		if invalid || err != nil || len(fingerprint) != 32 || hex.EncodeToString(fingerprint) != cfg.Fingerprint {
			r.coordinatorMu.Lock()
			r.coordinatorStarting = false
			r.coordinatorMu.Unlock()
			return ErrCoordinatorInvalid
		}
		cfg.TaskClasses = append(append([]string(nil), cfg.TaskClasses...), appcoord.FileRepairTaskClass)
		cfg.Admissions[appcoord.FileRepairTaskClass] = cfg.CoreAdmission
		w := r.fileRepairWorker
		cfg.Pools = append(append([]appcoord.TaskPoolConfig(nil), cfg.Pools...), appcoord.TaskPoolConfig{
			ClassID: appcoord.FileRepairTaskClass, Enabled: true, Concurrency: w.Concurrency, LeaseDuration: w.LeaseDuration,
			TaskTimeout: w.TaskTimeout, PollInterval: w.PollInterval, Executor: appcoord.FileRepairExecutor{Store: r.fileRepairs},
		})
		raw, _ := json.Marshal(struct {
			Fingerprint string
			Worker      hostconfig.FileRepairWorkerConfig
		}{cfg.Fingerprint, w})
		hash := sha256.Sum256(raw)
		cfg.Fingerprint = hex.EncodeToString(hash[:])
	}
	if r.migrationStorage != nil {
		inventory, inventoryErr := r.shardManager.StaticInventoryFingerprint()
		if inventoryErr != nil {
			r.coordinatorMu.Lock()
			r.coordinatorStarting = false
			r.coordinatorMu.Unlock()
			return inventoryErr
		}
		fingerprint, decodeErr := hex.DecodeString(cfg.Fingerprint)
		if decodeErr != nil || len(fingerprint) != 32 || hex.EncodeToString(fingerprint) != cfg.Fingerprint {
			r.coordinatorMu.Lock()
			r.coordinatorStarting = false
			r.coordinatorMu.Unlock()
			return ErrCoordinatorInvalid
		}
		for _, class := range cfg.TaskClasses {
			if class == appcoord.PartitionTaskClass {
				r.coordinatorMu.Lock()
				r.coordinatorStarting = false
				r.coordinatorMu.Unlock()
				return ErrCoordinatorInvalid
			}
		}
		for _, pool := range cfg.Pools {
			if pool.ClassID == appcoord.PartitionTaskClass {
				r.coordinatorMu.Lock()
				r.coordinatorStarting = false
				r.coordinatorMu.Unlock()
				return ErrCoordinatorInvalid
			}
		}
		if cfg.MaxChildrenPerTask < 1 {
			r.coordinatorMu.Lock()
			r.coordinatorStarting = false
			r.coordinatorMu.Unlock()
			return ErrCoordinatorInvalid
		}
		cfg.TaskClasses = append(append([]string(nil), cfg.TaskClasses...), appcoord.PartitionTaskClass)
		cfg.Admissions[appcoord.PartitionTaskClass] = cfg.CoreAdmission
		cfg.Pools = append(append([]appcoord.TaskPoolConfig(nil), cfg.Pools...), appcoord.TaskPoolConfig{
			ClassID: appcoord.PartitionTaskClass, Enabled: true, Concurrency: r.migrationWorker.Concurrency,
			LeaseDuration: r.migrationWorker.LeaseDuration, TaskTimeout: r.migrationWorker.TaskTimeout, PollInterval: r.migrationWorker.PollInterval,
			Executor: appcoord.PartitionExecutor{Workflow: appcoord.PartitionMigration{Decisions: r.migrationStorage.Catalog, Storage: *r.migrationStorage, ShouldCancel: r.shouldCancelAutomatic},
				Registrar: r.migrationStorage.Catalog, StepsPerTask: r.migrationWorker.StepsPerTask, MaxAttempts: cfg.MaxAttempts},
		})
		raw, _ := json.Marshal(struct {
			Fingerprint string
			Worker      hostconfig.MigrationWorkerConfig
			Inventory   string
		}{cfg.Fingerprint, r.migrationWorker, inventory})
		hash := sha256.Sum256(raw)
		cfg.Fingerprint = hex.EncodeToString(hash[:])
	}
	// Profiles share the same durable contract and fingerprint. Only local
	// execution is filtered, so a gateway can still submit every declared class.
	cfg.Pools = executionPools(r.executionProfile, cfg.Pools)
	service, err := bootstrap.NewCoordinator(r.database, cfg, r.telemetry)
	if err != nil {
		r.coordinatorMu.Lock()
		r.coordinatorStarting = false
		r.coordinatorMu.Unlock()
		return err
	}
	if err := service.Start(ctx); err != nil {
		closeErr := service.Close(context.Background())
		r.coordinatorMu.Lock()
		r.coordinatorStarting = false
		r.coordinatorMu.Unlock()
		return errors.Join(err, closeErr)
	}

	r.coordinatorMu.Lock()
	r.coordinator = service
	r.coordinatorShutdownTimeout = cfg.ShutdownTimeout
	r.coordinatorStarting = false
	r.coordinatorMu.Unlock()
	return nil
}

// ActivateCoordinator starts durable workers after the application composition
// has initialized every selected component.
func (r *Runtime) activateCoordinator(ctx context.Context) error {
	service := r.coordinatorService()
	if service == nil {
		return appcoord.ErrInstanceNotReady
	}
	if err := service.Activate(ctx); err != nil {
		return err
	}
	return r.startAutoBalance(service)
}

func (r *Runtime) coordinatorReady() bool {
	service := r.coordinatorService()
	return service != nil && service.Ready()
}

// CoordinatorStartupReady checks instance/lease prerequisites before the
// composition's final worker-activation phase.
func (r *Runtime) coordinatorStartupReady(ctx context.Context) error {
	if ctx == nil {
		return ErrCoordinatorInvalid
	}
	service := r.coordinatorService()
	if service == nil {
		return appcoord.ErrInstanceNotReady
	}
	return service.CheckStartup(ctx)
}

// StopCoordinator stops accepting and executing workflow tasks while leaving
// Core storage available for other component shutdown and handler cleanup.
func (r *Runtime) stopCoordinator(ctx context.Context) error {
	if ctx == nil {
		return ErrCoordinatorInvalid
	}
	return r.closeCoordinator(ctx)
}

// CoordinatorErrors exposes only fatal Coordinator failures to the outer
// lifecycle. Storage maintenance and cache-listener warnings use Runtime.Errors.
func (r *Runtime) coordinatorErrors() <-chan error {
	service := r.coordinatorService()
	if service != nil {
		return service.Errors()
	}
	closed := make(chan error)
	close(closed)
	return closed
}

func (r *Runtime) newWorkflowClient(taskClass string) (*WorkflowClient, error) {
	service := r.coordinatorService()
	if service == nil {
		return nil, appcoord.ErrInstanceNotReady
	}
	return service.NewWorkflowClient(taskClass)
}

// NewWorkflowControl exposes workflow summaries, task graphs, and task retry.
// HTTP adapters must authenticate and authorize each request before using it.
func (r *Runtime) newWorkflowControl() (*WorkflowControl, error) {
	service := r.coordinatorService()
	if service == nil {
		return nil, appcoord.ErrInstanceNotReady
	}
	return service.NewWorkflowControl()
}

func (r *Runtime) coordinatorService() *appcoord.Service {
	if r == nil {
		return nil
	}
	r.coordinatorMu.RLock()
	defer r.coordinatorMu.RUnlock()
	return r.coordinator
}

func (r *Runtime) closeCoordinator(ctx context.Context) error {
	if r == nil {
		return nil
	}
	r.coordinatorMu.Lock()
	service := r.coordinator
	if service != nil {
		r.coordinatorStopping = true
	}
	cancel, done := r.balanceCancel, r.balanceDone
	r.coordinatorMu.Unlock()
	if service == nil {
		return nil
	}
	if cancel != nil {
		cancel()
	}
	if done != nil {
		select {
		case <-done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if err := service.Close(ctx); err != nil {
		return err
	}
	r.coordinatorMu.Lock()
	if r.coordinator == service {
		r.coordinator = nil
		r.balanceCancel, r.balanceDone = nil, nil
	}
	r.coordinatorMu.Unlock()
	return nil
}

func IsCoordinatorConflict(err error) bool {
	return errors.Is(err, ErrCoordinatorConflict) || errors.Is(err, ErrCoordinatorStale)
}

// executionPools preserves the declared classes while disabling local handlers
// outside the selected execution profile. It never mutates the caller's slice.
func executionPools(profile hostconfig.ExecutionProfile, pools []appcoord.TaskPoolConfig) []appcoord.TaskPoolConfig {
	result := append([]appcoord.TaskPoolConfig(nil), pools...)
	for i, pool := range result {
		maintenance := pool.ClassID == appcoord.FileRepairTaskClass || pool.ClassID == appcoord.PartitionTaskClass
		allowed := profile.RunsWorkers()
		if maintenance {
			allowed = profile.RunsMaintenance()
		}
		if !allowed {
			result[i].Enabled, result[i].Executor = false, nil
		}
	}
	return result
}
