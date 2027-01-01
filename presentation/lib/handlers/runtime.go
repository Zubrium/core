package handlers

import (
	"context"
	"errors"
	"fmt"
	"github.com/Zubrium/core/v3/application/routing"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Zubrium/core/v3/infrastructure/db/repositories"
	"github.com/Zubrium/core/v3/presentation/lib/bootstrap"
	"github.com/Zubrium/core/v3/presentation/lib/config"

	appcache "github.com/Zubrium/core/v3/application/cache"
	appcoord "github.com/Zubrium/core/v3/application/coordination"
	appidentity "github.com/Zubrium/core/v3/application/identity"
	appmaintenance "github.com/Zubrium/core/v3/application/maintenance"
	"github.com/Zubrium/core/v3/application/resource"
	"github.com/Zubrium/core/v3/application/storage"
	"github.com/Zubrium/core/v3/domain/data"
	objectdomain "github.com/Zubrium/core/v3/domain/storage"
	"github.com/Zubrium/core/v3/domain/telemetry"
	"github.com/Zubrium/core/v3/infrastructure/db"
	"github.com/Zubrium/core/v3/infrastructure/db/ephemeral"
	"github.com/Zubrium/core/v3/infrastructure/storage/lock"
)

type Runtime struct {
	executionProfile    config.ExecutionProfile
	fileRepairs         *repositories.FileRepairs
	fileRepairWorker    config.FileRepairWorkerConfig
	directory           *routing.Directory
	migrationStorage    *repositories.MigrationStorage
	shardManager        *bootstrap.ShardManager
	shardSyncDone       chan struct{}
	autoSQLite          bool
	migrationWorker     config.MigrationWorkerConfig
	shardingAccess      config.ShardingAccess
	autoBalance         *config.AutoBalanceConfig
	balanceCancel       context.CancelFunc
	balanceDone         chan struct{}
	coordinatorStopping bool
	closeShards         func() error
	telemetry           telemetry.Observer
	resources           *resource.Manager
	writerResources     *resource.Manager
	database            db.Pool

	watch                      bootstrap.InvalidationSource
	objects                    objectdomain.Store
	closeReplicas              func() error
	localLocks                 []*lock.Lock
	files                      storage.Service
	fileIndex                  storage.IndexService
	staging                    storage.StagingService
	moduleDataRepository       data.Repository
	moduleDataMemory           *ephemeral.ModuleData
	identities                 *appidentity.Service
	sessions                   *appidentity.SessionService
	maintenance                *appmaintenance.Service
	cacheStore                 *appcache.Store
	warmup                     *appcache.Runner
	refreshDone                chan struct{}
	registry                   *Registry
	cancel                     context.CancelFunc
	done                       chan struct{}
	notifyDone                 chan struct{}
	errors                     chan error
	configurationMu            sync.Mutex
	configuration              *Configuration
	closeMu                    sync.Mutex
	closed                     bool
	databaseClosed             atomic.Bool
	moduleDataMu               sync.Mutex
	moduleData                 map[string]struct{}
	moduleDataLimits           ModuleDataLimits
	coordinatorMu              sync.RWMutex
	coordinator                *appcoord.Service
	coordinatorStarting        bool
	coordinatorShutdownTimeout time.Duration
}

func (r *Runtime) Close() error {
	if r == nil {
		return errors.New("invalid core runtime")
	}
	timeout := r.coordinatorShutdownDuration()
	if timeout <= 0 {
		return r.CloseContext(context.Background())
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return r.CloseContext(ctx)
}

// CloseContext stops the Coordinator and all Core background processes before
// closing the selected Core database. A timed out shutdown leaves the pool open so cooperative
// task handlers can finish safely and a later call can await cleanup.
func (r *Runtime) CloseContext(ctx context.Context) error {
	if r == nil || r.database == nil || ctx == nil {
		return errors.New("invalid core runtime")
	}
	r.closeMu.Lock()
	defer r.closeMu.Unlock()
	if r.closed {
		return nil
	}
	r.configurationMu.Lock()
	if r.configuration != nil {
		if err := r.configuration.shutdown(ctx); err != nil {
			r.configurationMu.Unlock()
			return err
		}
	}
	r.configurationMu.Unlock()
	if err := r.closeCoordinator(ctx); err != nil {
		return err
	}
	if r.cancel != nil {
		r.cancel()
		for _, done := range []<-chan struct{}{r.done, r.notifyDone, r.refreshDone, r.shardSyncDone} {
			if done == nil {
				continue
			}
			select {
			case <-done:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
	if r.moduleDataMemory != nil {
		r.moduleDataMemory.Close()
	}
	if r.sessions != nil {
		r.sessions.Close()
	}
	if r.objects != nil {
		if err := r.objects.Close(); err != nil {
			return fmt.Errorf("close Core object store: %w", err)
		}
		r.objects = nil
	}
	if r.closeReplicas != nil {
		if err := r.closeReplicas(); err != nil {
			return fmt.Errorf("close Core file replicas: %w", err)
		}
		r.closeReplicas = nil
	}
	if r.closeShards != nil {
		if err := r.closeShards(); err != nil {
			return fmt.Errorf("close Core shards: %w", err)
		}
		r.closeShards = nil
	}
	r.resources.Close()
	r.writerResources.Close()
	if !r.databaseClosed.Load() {
		if err := r.database.Close(); err != nil {
			return fmt.Errorf("close Core database: %w", err)
		}
		r.databaseClosed.Store(true)
	}

	r.watch = nil
	for i := len(r.localLocks) - 1; i >= 0; i-- {
		if err := r.localLocks[i].Close(); err != nil {
			return fmt.Errorf("release Core local storage lock: %w", err)
		}
	}
	r.localLocks = nil
	r.closed = true
	return nil
}

func (r *Runtime) coordinatorShutdownDuration() time.Duration {
	if r == nil {
		return 0
	}
	r.coordinatorMu.RLock()
	defer r.coordinatorMu.RUnlock()
	return r.coordinatorShutdownTimeout
}

func (r *Runtime) valid() error {
	if r == nil || r.database == nil || r.databaseClosed.Load() {
		return errors.New("invalid core runtime")
	}
	return nil
}
