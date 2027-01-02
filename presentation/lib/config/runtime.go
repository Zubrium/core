package config

import (
	"errors"
	"fmt"
	"path/filepath"
	"time"

	appaccess "github.com/Zubrium/core/v3/application/access"
	appcache "github.com/Zubrium/core/v3/application/cache"
	appengine "github.com/Zubrium/core/v3/application/data"
	"github.com/Zubrium/core/v3/application/resource"
	"github.com/Zubrium/core/v3/domain/access"
	"github.com/Zubrium/core/v3/domain/files"
	blockdomain "github.com/Zubrium/core/v3/domain/storage"
	"github.com/Zubrium/core/v3/domain/telemetry"
	"github.com/Zubrium/core/v3/domain/topology"
	mariaadapter "github.com/Zubrium/core/v3/infrastructure/db/adapters/mariadb"
	"github.com/Zubrium/core/v3/infrastructure/db/adapters/postgres"
	objectstorage "github.com/Zubrium/core/v3/infrastructure/storage"
)

// ResourceConfig and ResourceLane configure the shared SQL admission budget.
type TelemetryObserver = telemetry.Observer
type TelemetryOperation = telemetry.Operation
type TelemetryOutcome = telemetry.Outcome
type TelemetryEvent = telemetry.Event
type TelemetrySpan = telemetry.Span

const (
	TelemetryResourceCritical                      = telemetry.ResourceCritical
	TelemetryResourceInteractive                   = telemetry.ResourceInteractive
	TelemetryResourceBackground                    = telemetry.ResourceBackground
	TelemetryCoordinatorStart                      = telemetry.CoordinatorStart
	TelemetryResourcePinnedCritical                = telemetry.ResourcePinnedCritical
	TelemetryResourcePinnedInteractive             = telemetry.ResourcePinnedInteractive
	TelemetryResourcePinnedBackground              = telemetry.ResourcePinnedBackground
	TelemetryResourceWriterCritical                = telemetry.ResourceWriterCritical
	TelemetryResourceWriterInteractive             = telemetry.ResourceWriterInteractive
	TelemetryResourceWriterBackground              = telemetry.ResourceWriterBackground
	TelemetrySuccess                               = telemetry.Success
	TelemetryOverloaded                            = telemetry.Overloaded
	TelemetryCancelled                             = telemetry.Cancelled
	TelemetryFailed                                = telemetry.Failed
	TelemetryCoordinatorFatal                      = telemetry.CoordinatorFatal
	TelemetryCoordinatorAcknowledgementUnconfirmed = telemetry.CoordinatorAcknowledgementUnconfirmed
)

type ResourceConfig = resource.Config
type ResourceLane = resource.Lane

type FileBlockConfig = blockdomain.BlockConfig
type FileReadPolicy = files.ReadPolicy
type FileClass = files.Class

const (
	FileCritical    = files.Critical
	FileRebuildable = files.Rebuildable
	FileEphemeral   = files.Ephemeral
)

type PlacementResource = topology.Resource
type PlacementProof = topology.PlacementProof
type PlacementCopy = topology.Copy
type PrimaryLease = topology.PrimaryLease
type ResilienceProfile = topology.ResilienceProfile
type PlacementVerifier = topology.PlacementVerifier

const (
	Standalone = topology.Standalone
	MultiDisk  = topology.MultiDisk
	MultiNode  = topology.MultiNode
	MultiZone  = topology.MultiZone
)

const (
	RevokeActive = files.RevokeActive
	DrainActive  = files.DrainActive
)

// FileReplicationConfig explicitly identifies physical destinations and their
// failure domains. Keep old target IDs configured until their files are deleted.
type FileRepairWorkerConfig struct {
	Concurrency, ScanBatchSize                                          int
	LeaseDuration, TaskTimeout, PollInterval, ReportTimeout, RetryAfter time.Duration
}

// FileShardingConfig explicitly opts new objects into deterministic placement.
type FileShardingConfig struct{ Strategy string }

type FileReplicationConfig struct {
	Sharding *FileShardingConfig
	Worker   FileRepairWorkerConfig
	Targets  []FileReplicaTarget
	Policies map[files.Class]FileReplicaPolicy
}
type FileReplicaPolicy struct{ Copies, Minimum int }
type FileReplicaTarget struct {
	ID            string
	FailureDomain string
	Store         ObjectStoreConfig
}
type RuntimeConfig struct {
	ExecutionProfile         ExecutionProfile
	ResilienceProfile        ResilienceProfile
	PlacementVerifier        PlacementVerifier
	FileReadPolicies         map[files.Class]FileReadPolicy
	FileBlocks               *FileBlockConfig
	FileReplication          *FileReplicationConfig
	Sharding                 *ShardingConfig
	Telemetry                TelemetryObserver
	Resources                ResourceConfig
	Database                 DatabaseConfig
	MigrationDatabaseURL     string
	ObjectStore              ObjectStoreConfig
	BootstrapSecret          string
	AtlasBinary              string
	MigrationLockTimeout     time.Duration
	AccessGroups             map[string]access.Level
	InvalidationBatchSize    int
	InvalidationBatchWindow  time.Duration
	CacheEnabled             bool
	CacheStore               appcache.StoreConfig
	CacheObserver            appcache.Observer
	Warmup                   appcache.Config
	MaxMetadataBytes         int64
	MaxObjectBytes           int64
	MaxCachedObjectBytes     int64
	MaintenanceInterval      time.Duration
	MaintenanceTimeout       time.Duration
	PendingTTL               time.Duration
	MaintenanceBatchSize     int
	SessionIdleTTL           time.Duration
	SessionRenewInterval     time.Duration
	SessionAbsoluteTTL       time.Duration
	EphemeralSessionCapacity int
	ModuleData               appengine.ModuleDataLimits
}

const MaxS3PutObjectBytes = objectstorage.MaxPutObjectBytes

const (
	DatabaseTypePostgres = "postgres"
	DatabaseTypeSQLite   = "sqlite"
	DatabaseTypeMariaDB  = "mariadb"
)

// MinRuntimeDatabaseConnections leaves one connection for LISTEN and two for
// one concurrent streaming upload's staged read and final object write.
const MinRuntimeDatabaseConnections int32 = 3

type PrimaryMode string

const (
	LocalPrimary   PrimaryMode = "local"
	StablePrimary  PrimaryMode = "stable"
	DynamicPrimary PrimaryMode = "dynamic"
)

type PrimaryResolver = topology.PrimaryResolver
type PrimaryResource = topology.Resource
type ReplicaVerifier = topology.ReplicaVerifier
type ReadReplicaConfig struct {
	Endpoints   []string
	Verifier    ReplicaVerifier `json:"-"`
	Fallback    ResourceConfig
	ReadTimeout time.Duration
}

type DatabaseConfig struct {
	PrimaryMode                                              PrimaryMode
	PrimaryResolver                                          PrimaryResolver `json:"-"`
	ReadReplicas                                             *ReadReplicaConfig
	Type                                                     string
	URL                                                      string
	SQLitePath                                               string
	SQLiteBusyTimeout                                        time.Duration
	MinConnections, MaxConnections                           int32
	ConnectTimeout, MaxLifetime, MaxIdleTime, HealthInterval time.Duration
}

type ObjectStoreConfig struct {
	Type      string
	Directory string
	S3        S3Config
}

type S3Config struct {
	Endpoint, Region, Bucket, AccessKey, SecretKey string
	PathStyle                                      bool
	AllowInsecureHTTP                              bool
	InsecureAllowedHosts                           []string
	MultipartPartBytes                             int64
	MultipartAbortTimeout                          time.Duration
	PrivacyPolicy                                  string
}

// ValidateSettings checks operator settings before the host attaches its cache
// observer. Runtime startup always uses Validate, including on physical shards.
func (cfg RuntimeConfig) ValidateSettings() error { return cfg.validate(false) }

func (cfg RuntimeConfig) Validate() error { return cfg.validate(true) }

func (cfg RuntimeConfig) validate(requireObserver bool) error {
	switch cfg.ExecutionProfile {
	case Full, Gateway, Worker, Maintenance:
	default:
		return errors.New("explicit core execution profile is required")
	}
	switch cfg.ResilienceProfile {
	case Standalone:
		if cfg.PlacementVerifier != nil {
			return errors.New("standalone profile does not use a placement verifier")
		}
	case MultiDisk, MultiNode, MultiZone:
		if cfg.PlacementVerifier == nil {
			return errors.New("resilient profile requires a trusted placement verifier")
		}
	default:
		return errors.New("explicit resilience profile is required")
	}

	if len(cfg.FileReadPolicies) != len(files.Classes()) {
		return errors.New("explicit file class read policies are required")
	}
	for _, class := range files.Classes() {
		if policy, ok := cfg.FileReadPolicies[class]; !ok || !policy.Valid() {
			return errors.New("invalid file class read policy")
		}
	}
	if cfg.FileReplication != nil {
		r := cfg.FileReplication
		if len(r.Policies) != len(files.Classes()) {
			return errors.New("explicit file class replication policies are required")
		}
		for _, class := range files.Classes() {
			p, ok := r.Policies[class]
			if !ok || p.Minimum < 1 || p.Copies < p.Minimum || p.Copies > len(r.Targets) ||
				(class == files.Critical && cfg.ResilienceProfile != Standalone && p.Minimum < 2) {
				return errors.New("invalid file class replication policy")
			}
		}
		if r.Sharding != nil && r.Sharding.Strategy != "hash" {
			return errors.New("invalid file sharding strategy")
		}
		w := r.Worker
		if w.Concurrency < 1 || w.Concurrency > 256 || w.ScanBatchSize < 1 || w.ScanBatchSize > 10000 || w.LeaseDuration < 3*time.Second || w.TaskTimeout <= 0 || w.PollInterval <= 0 || w.ReportTimeout <= 0 || w.RetryAfter <= 0 {
			return errors.New("invalid file repair worker configuration")
		}
		if cfg.FileBlocks == nil || len(r.Targets) > 256 {
			return errors.New("invalid file replication configuration")
		}
	}
	if cfg.FileBlocks != nil {
		b := cfg.FileBlocks
		if b.BlockBytes < 1 || b.BlockBytes > 4<<20 || b.MaxBlocks < 1 || b.MaxBlocks > 1<<20 || cfg.MaxObjectBytes > int64(b.BlockBytes)*int64(b.MaxBlocks) {
			return errors.New("invalid file block verification configuration")
		}
	}
	if err := cfg.validateShards(requireObserver); err != nil {
		return err
	}
	manager, resourceErr := resource.New(cfg.Resources)
	if resourceErr != nil {
		return resourceErr
	}
	manager.Close()
	maxSQL := int(cfg.Database.MaxConnections)
	if cfg.Database.Type == DatabaseTypePostgres {
		maxSQL--
	} // dedicated LISTEN connection
	if cfg.Resources.PinnedConnections < 1 || cfg.Resources.Total > maxSQL || cfg.Resources.PinnedConnections > maxSQL-cfg.Resources.Total {
		return errors.New("explicit SQL and pinned resource budgets must fit database connection capacity")
	}

	if cfg.MaxMetadataBytes <= 0 || cfg.MaxMetadataBytes > 16<<20 || cfg.MaxObjectBytes <= 0 || cfg.MaxCachedObjectBytes < 0 || cfg.MaxCachedObjectBytes > cfg.MaxObjectBytes ||
		cfg.MaxObjectBytes > MaxS3PutObjectBytes || cfg.MaintenanceInterval <= 0 || cfg.MaintenanceTimeout <= 0 || cfg.PendingTTL <= 0 || cfg.MaintenanceBatchSize <= 0 ||
		cfg.EphemeralSessionCapacity <= 0 || cfg.SessionIdleTTL <= 0 || cfg.SessionRenewInterval <= 0 || cfg.SessionRenewInterval >= cfg.SessionIdleTTL || cfg.SessionAbsoluteTTL < cfg.SessionIdleTTL || cfg.SessionAbsoluteTTL > 365*24*time.Hour || !appengine.ValidModuleDataLimits(cfg.ModuleData) {
		return errors.New("invalid core storage, Atlas, or maintenance configuration")
	}
	if r := cfg.Database.ReadReplicas; r != nil {
		if cfg.Database.Type == DatabaseTypeSQLite || r.Verifier == nil || len(r.Endpoints) == 0 || r.ReadTimeout <= 0 {
			return errors.New("read replicas require server database, verified endpoints and explicit timeout")
		}
		seen := map[string]bool{}
		for _, endpoint := range r.Endpoints {
			if endpoint == "" || endpoint == cfg.Database.URL || seen[endpoint] {
				return errors.New("invalid or duplicate read replica endpoint")
			}
			seen[endpoint] = true
		}
		budget, err := resource.New(r.Fallback)
		if err != nil {
			return errors.New("invalid primary fallback resource budget")
		}
		budget.Close()
	}
	switch cfg.Database.PrimaryMode {
	case LocalPrimary:
		if cfg.Database.Type != DatabaseTypeSQLite || cfg.Database.PrimaryResolver != nil {
			return errors.New("local primary requires SQLite without discovery")
		}
	case StablePrimary:
		if cfg.Database.Type == DatabaseTypeSQLite || cfg.Database.PrimaryResolver != nil {
			return errors.New("stable primary requires a server without discovery")
		}
	case DynamicPrimary:
		if cfg.Database.Type == DatabaseTypeSQLite || cfg.Database.PrimaryResolver == nil {
			return errors.New("dynamic primary requires a server and trusted resolver")
		}
	default:
		return errors.New("explicit database primary mode is required")
	}
	switch cfg.Database.Type {
	case DatabaseTypePostgres:
		if cfg.MigrationDatabaseURL == "" || cfg.AtlasBinary == "" || cfg.MigrationLockTimeout <= 0 || cfg.Database.MaxConnections < MinRuntimeDatabaseConnections {
			return errors.New("PostgreSQL requires separate runtime/migration credentials, Atlas, and explicit pool limits")
		}
		if err := ValidateDatabaseURLs(cfg.Database.URL, cfg.MigrationDatabaseURL); err != nil {
			return err
		}
	case DatabaseTypeSQLite:
		if cfg.Database.URL != "" || cfg.MigrationDatabaseURL != "" || cfg.AtlasBinary != "" || cfg.MigrationLockTimeout != 0 ||
			cfg.Database.SQLitePath == "" || !filepath.IsAbs(cfg.Database.SQLitePath) || filepath.Clean(cfg.Database.SQLitePath) != cfg.Database.SQLitePath || cfg.Database.SQLitePath == string(filepath.Separator) ||
			cfg.Database.MinConnections != 0 || cfg.Database.MaxConnections < 1 || cfg.Database.SQLiteBusyTimeout < time.Millisecond ||
			cfg.Database.ConnectTimeout != 0 || cfg.Database.MaxLifetime != 0 || cfg.Database.MaxIdleTime != 0 || cfg.Database.HealthInterval != 0 {
			return errors.New("SQLite requires a private absolute path and explicit connection/busy-timeout limits without PostgreSQL settings")
		}
	case DatabaseTypeMariaDB:
		if cfg.MigrationDatabaseURL == "" || cfg.AtlasBinary == "" || cfg.MigrationLockTimeout <= 0 ||
			cfg.Database.MaxConnections < 1 || cfg.Database.MinConnections != 0 || cfg.Database.ConnectTimeout <= 0 ||
			cfg.Database.MaxLifetime <= 0 || cfg.Database.MaxIdleTime <= 0 || cfg.Database.HealthInterval != 0 ||
			cfg.Database.SQLitePath != "" || cfg.Database.SQLiteBusyTimeout != 0 {
			return errors.New("MariaDB requires explicit pool limits, Atlas and separate migration credentials")
		}
		if err := mariaadapter.ValidateMariaDBURLs(cfg.Database.URL, cfg.MigrationDatabaseURL); err != nil {
			return err
		}
	default:
		return errors.New("core database type must be postgres, sqlite or mariadb")
	}
	if cfg.AccessGroups == nil {
		return errors.New("core access_groups must be configured explicitly")
	}
	for key, level := range cfg.AccessGroups {
		if !appaccess.ValidGroupKey(key) || level > access.LevelWrite {
			return errors.New("invalid configured access group")
		}
	}
	if cfg.CacheEnabled {
		if requireObserver && cfg.CacheObserver == nil {
			return errors.New("core cache observer is not configured")
		}
		// Epoch source and cache factory are internal Core dependencies and
		// are injected by newCacheStoreConfig; only operator bounds are
		// validated before the runtime starts.
		if err := cfg.CacheStore.ValidateBounds(); err != nil {
			return fmt.Errorf("invalid core cache configuration: %w", err)
		}
		if err := cfg.Warmup.Validate(); err != nil {
			return fmt.Errorf("invalid core cache warm-up configuration: %w", err)
		}
	}

	return nil
}

func ValidateDatabaseURLs(runtimeURL, migrationURL string) error {
	return postgres.ValidateDatabaseURLs(runtimeURL, migrationURL)
}

// ValidateMariaDBURLs verifies that runtime and migration identities share one
// explicit endpoint and database while using distinct credentials.
func ValidateMariaDBURLs(runtimeURL, migrationURL string) error {
	return mariaadapter.ValidateMariaDBURLs(runtimeURL, migrationURL)
}
