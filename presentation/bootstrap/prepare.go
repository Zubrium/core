package bootstrap

import (
	"context"
	"errors"
	"fmt"
	"github.com/Zubrium/core/v3/application/routing"
	"path/filepath"

	appcache "github.com/Zubrium/core/v3/application/cache"
	appidentity "github.com/Zubrium/core/v3/application/identity"
	appmaintenance "github.com/Zubrium/core/v3/application/maintenance"
	"github.com/Zubrium/core/v3/application/resource"
	"github.com/Zubrium/core/v3/application/storage"
	"github.com/Zubrium/core/v3/domain/data"
	objectdomain "github.com/Zubrium/core/v3/domain/storage"
	"github.com/Zubrium/core/v3/infrastructure/db"
	"github.com/Zubrium/core/v3/infrastructure/db/ephemeral"
	"github.com/Zubrium/core/v3/infrastructure/db/repositories"
	"github.com/Zubrium/core/v3/infrastructure/identity"
	objectinfra "github.com/Zubrium/core/v3/infrastructure/storage"
	"github.com/Zubrium/core/v3/infrastructure/storage/lock"
	s3store "github.com/Zubrium/core/v3/infrastructure/storage/s3"
	"github.com/Zubrium/core/v3/presentation/config"
)

// Dependencies contains resources whose ownership passes to the runtime
// only after every startup step has succeeded.
type Dependencies struct {
	Directory        *routing.Directory
	MigrationStorage *repositories.MigrationStorage
	MigrationWorker  config.MigrationWorkerConfig
	ShardingAccess   config.ShardingAccess
	CloseShards      func() error
	Resources        *resource.Manager
	WriterResources  *resource.Manager
	Database         db.Pool

	Watch                InvalidationSource
	Objects              objectdomain.Store
	LocalLocks           []*lock.Lock
	Files                storage.Service
	FileIndex            storage.IndexService
	Staging              storage.StagingService
	ModuleDataRepository data.Repository
	ModuleDataMemory     *ephemeral.ModuleData
	Identities           *appidentity.Service
	Sessions             *appidentity.SessionService
	Maintenance          *appmaintenance.Service
	CacheStore           *appcache.Store
	Warmup               *appcache.Runner
}

// Prepare verifies the private storage boundary, initializes a fresh Atlas schema
// if necessary, and creates the bootstrap account only after migration succeeds.
func Prepare(ctx context.Context, cfg config.RuntimeConfig) (*Dependencies, string, error) {
	if err := cfg.Validate(); err != nil {
		return nil, "", err
	}
	var localLocks []*lock.Lock
	if cfg.ObjectStore.Type == string(TypeFS) {
		lock, err := lock.Acquire(filepath.Join(cfg.ObjectStore.Directory, ".website-engine.lock"))
		if err != nil {
			return nil, "", err
		}
		localLocks = append(localLocks, lock)
	}
	started := false
	defer func() {
		if !started {
			for i := len(localLocks) - 1; i >= 0; i-- {
				_ = localLocks[i].Close()
			}
		}
	}()
	objects, err := Open(ctx, Config{
		Type:      Type(cfg.ObjectStore.Type),
		Directory: cfg.ObjectStore.Directory,
		S3:        s3store.S3Config(cfg.ObjectStore.S3),
	})
	if err != nil {
		return nil, "", err
	}
	objectStoreStarted := false
	defer func() {
		if !objectStoreStarted {
			_ = objects.Close()
		}
	}()
	if recovery, ok := objects.(interface{ Recover(context.Context) error }); ok {
		if err := recovery.Recover(ctx); err != nil {
			return nil, "", fmt.Errorf("recover local object store: %w", err)
		}
	}
	existingSQLite := cfg.Sharding != nil
	if cfg.Sharding != nil {
		for _, assignment := range cfg.Sharding.Assignments {
			if assignment.Initialize {
				existingSQLite = false
				break
			}
		}
	}
	conn, err := openDatabase(ctx, cfg, existingSQLite)
	if err != nil {
		return nil, "", err
	}
	database, sqliteDatabase := conn.pool, conn.writer
	resources, err := resource.NewObserved(cfg.Resources, cfg.Telemetry)
	if err != nil {
		_ = database.Close()
		return nil, "", err
	}
	var writerResources *resource.Manager
	if sqliteDatabase != nil {
		writerResources, err = resource.NewSerial(cfg.Resources)
		if err != nil {
			resources.Close()
			_ = database.Close()
			return nil, "", err
		}
		sqliteDatabase.SetWriterAdmission(writerResources)
	}
	database = db.LimitedPool{Pool: database,
		Manager: resources}
	failed := true
	defer func() {
		if failed {
			resources.Close()
			writerResources.Close()
			_ = database.Close()
		}
	}()
	directory, migrationStorage, closeShards, err := openShards(ctx, cfg, database, resources)
	if err != nil {
		return nil, "", err
	}
	defer func() {
		if failed && closeShards != nil {
			_ = closeShards()
		}
	}()
	identities, err := appidentity.NewService(repositories.IdentityRepository{Pool: database})
	if err != nil {
		return nil, "", fmt.Errorf("initialize Core identity service: %w", err)
	}
	ephemeralSessions, err := identity.NewEphemeralSessions(cfg.EphemeralSessionCapacity)
	if err != nil {
		return nil, "", fmt.Errorf("initialize ephemeral sessions: %w", err)
	}
	sessions, err := appidentity.NewSessionService(repositories.IdentityRepository{Pool: database}, ephemeralSessions, cfg.SessionIdleTTL, cfg.SessionAbsoluteTTL, cfg.SessionRenewInterval)
	if err != nil {
		return nil, "", fmt.Errorf("initialize Core sessions service: %w", err)
	}
	secret, _, err := identities.Bootstrap(ctx, cfg.BootstrapSecret, cfg.AccessGroups)
	if err != nil {
		return nil, "", fmt.Errorf("bootstrap Core: %w", err)
	}
	metadata := repositories.Objects{Pool: database}
	writer := repositories.Creator{Pool: database, Blocks: cfg.FileBlocks,
		Store:            objects,
		MaxMetadataBytes: cfg.MaxMetadataBytes}

	files := storage.NewService(metadata, objects, writer, writer, writer,
		cfg.MaxObjectBytes, cfg.MaxMetadataBytes, cfg.MaxCachedObjectBytes)
	files = files.WithBlockVerification(objectinfra.VerifiedStoreReader{Store: objects})

	var cacheStore *appcache.Store
	var warmup *appcache.Runner
	if cfg.CacheEnabled {
		epoch := repositories.CacheEpochSource{Pool: database}
		storeConfig := CacheStoreConfig(cfg, epoch)
		cacheStore, err = appcache.NewStore(storeConfig)
		if err != nil {
			return nil, "", fmt.Errorf("initialize Core cache: %w", err)
		}
		authorizer := coreAuthorizer{metadata: metadata,
			epoch: epoch}
		files = files.WithAuthorizationCache(cacheStore, authorizer)
		warmup, err = appcache.NewRunner(cfg.Warmup, appcache.Dependencies{
			Store:      cacheStore,
			Observer:   cfg.CacheObserver,
			Authorizer: authorizer,
			Metadata:   coreMetadataSource{metadata: metadata},
			Bytes:      coreBytesSource{bytes: objects},
			Epoch:      epoch,
		})
		if err != nil {
			return nil, "", fmt.Errorf("initialize Core cache warm-up: %w", err)
		}
		result, runErr := warmup.Run(ctx)
		if runErr != nil || !result.Ready {
			if runErr == nil {
				runErr = errors.New("required cache warm-up keys were not ready")
			}
			return nil, "", fmt.Errorf("warm Core caches: %w", runErr)
		}
	}

	fileIndex := storage.NewIndexService(repositories.FileIndexRepository{Pool: database})
	staging := storage.NewStagingService(repositories.StagingRepository{Pool: database,
		Store:    objects,
		MaxBytes: cfg.MaxObjectBytes}, cfg.MaxObjectBytes)
	moduleDataRepository := repositories.ModuleDataRepository{Pool: database}
	moduleDataMemory, err := ephemeral.NewModuleData(cfg.ModuleData.MaxEphemeralRecords, cfg.ModuleData.MaxEphemeralBytes)
	if err != nil {
		return nil, "", fmt.Errorf("initialize Core ephemeral module data: %w", err)
	}
	defer func() {
		if failed {
			moduleDataMemory.Close()
		}
	}()
	maintenanceService, err := appmaintenance.NewService(
		repositories.MaintenanceRepository{Pool: database,
			Store: objects}, cfg.PendingTTL, cfg.MaintenanceBatchSize)
	if err != nil {
		return nil, "", fmt.Errorf("initialize Core maintenance service: %w", err)
	}
	failed = false
	objectStoreStarted = true
	started = true
	var migrationWorker config.MigrationWorkerConfig
	if cfg.Sharding != nil {
		migrationWorker = cfg.Sharding.MigrationWorker
	}
	return &Dependencies{
		Directory: directory, CloseShards: closeShards,
		MigrationStorage: migrationStorage, MigrationWorker: migrationWorker,
		ShardingAccess: func() config.ShardingAccess {
			if cfg.Sharding == nil {
				return config.ShardingAccess{}
			}
			return cfg.Sharding.Access
		}(),

		Resources:       resources,
		WriterResources: writerResources,
		Database:        database,

		Watch:                conn.watch,
		Objects:              objects,
		Files:                files,
		FileIndex:            fileIndex,
		Staging:              staging,
		ModuleDataRepository: moduleDataRepository,
		ModuleDataMemory:     moduleDataMemory,
		Identities:           identities,
		Sessions:             sessions,
		Maintenance:          maintenanceService,
		CacheStore:           cacheStore,
		Warmup:               warmup,
		LocalLocks:           localLocks,
	}, secret, nil
}

// Start transfers prepared resources to the runtime only on successful initialization.
func Start[T any](ctx context.Context, cfg config.RuntimeConfig, attach func(config.RuntimeConfig, *Dependencies) *T) (*T, string, error) {
	deps, secret, err := Prepare(ctx, cfg)
	if err != nil {
		return nil, "", err
	}
	return attach(cfg, deps), secret, nil
}
