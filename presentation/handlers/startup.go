package handlers

import (
	"context"

	"github.com/Zubrium/core/v3/presentation/bootstrap"
	hostconfig "github.com/Zubrium/core/v3/presentation/config"
)

// StartPrepared takes ownership of resources assembled by presentation.Start.
func StartPrepared(cfg hostconfig.RuntimeConfig, deps *bootstrap.Dependencies) *Runtime {
	workerCtx, cancel := context.WithCancel(context.Background())
	r := &Runtime{
		executionProfile: cfg.ExecutionProfile,
		directory:        deps.Directory, closeShards: deps.CloseShards,
		fileRepairs: deps.FileRepairs, fileRepairWorker: deps.FileRepairWorker,
		migrationStorage: deps.MigrationStorage, migrationWorker: deps.MigrationWorker, shardingAccess: deps.ShardingAccess,
		resources:       deps.Resources,
		writerResources: deps.WriterResources,
		database:        deps.Database,

		watch:                deps.Watch,
		objects:              deps.Objects,
		closeReplicas:        deps.CloseReplicas,
		files:                deps.Files,
		fileIndex:            deps.FileIndex,
		staging:              deps.Staging,
		moduleDataRepository: deps.ModuleDataRepository,
		moduleDataMemory:     deps.ModuleDataMemory,
		identities:           deps.Identities,
		sessions:             deps.Sessions,
		maintenance:          deps.Maintenance,
		cacheStore:           deps.CacheStore,
		warmup:               deps.Warmup,
		localLocks:           deps.LocalLocks,
		telemetry:            cfg.Telemetry,
		moduleDataLimits:     cfg.ModuleData,
		registry:             NewRegistry(),
		cancel:               cancel,
		done:                 make(chan struct{}),
		notifyDone:           make(chan struct{}),
		errors:               make(chan error, 8),
	}
	if cfg.Sharding != nil && cfg.ExecutionProfile.RunsMaintenance() {
		r.autoBalance = cfg.Sharding.AutoBalance
	}
	if r.warmup != nil && cfg.ExecutionProfile.ServesGateway() {
		r.refreshDone = make(chan struct{})
		go func() {
			defer close(r.refreshDone)
			if err := r.warmup.RefreshLoop(workerCtx); err != nil {
				r.report(err)
			}
		}()
	}
	if cfg.ExecutionProfile.RunsMaintenance() {
		go r.maintain(workerCtx, cfg)
	} else {
		close(r.done)
	}
	go r.listenInvalidations(workerCtx, cfg.InvalidationBatchSize, cfg.InvalidationBatchWindow)
	return r
}
