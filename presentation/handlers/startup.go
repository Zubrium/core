package handlers

import (
	"context"

	"github.com/Zubrium/core/v2/presentation/bootstrap"
	hostconfig "github.com/Zubrium/core/v2/presentation/config"
)

// Start verifies the private storage boundary, initializes a fresh Atlas schema
// if necessary, and creates the bootstrap account only after migration succeeds.
func Start(ctx context.Context, cfg hostconfig.RuntimeConfig) (*Runtime, string, error) {
	deps, secret, err := bootstrap.Prepare(ctx, cfg)
	if err != nil {
		return nil, "", err
	}
	workerCtx, cancel := context.WithCancel(context.Background())
	r := &Runtime{
		resources:       deps.Resources,
		writerResources: deps.WriterResources,
		database:        deps.Database,

		watch:                deps.Watch,
		objects:              deps.Objects,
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
	if r.warmup != nil {
		r.refreshDone = make(chan struct{})
		go func() {
			defer close(r.refreshDone)
			if err := r.warmup.RefreshLoop(workerCtx); err != nil {
				r.report(err)
			}
		}()
	}
	go r.maintain(workerCtx, cfg)
	go r.listenInvalidations(workerCtx, cfg.InvalidationBatchSize, cfg.InvalidationBatchWindow)
	return r, secret, nil
}
