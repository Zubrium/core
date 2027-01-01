//go:build core_test_sources

package handlers

import (
	"context"
	"testing"
	"time"

	appcache "github.com/Zubrium/core/v3/application/cache"
	"github.com/Zubrium/core/v3/domain/access"
	"github.com/Zubrium/core/v3/presentation/lib/bootstrap"
	hostconfig "github.com/Zubrium/core/v3/presentation/lib/config"
)

type wiringEpoch struct{}

func (wiringEpoch) AccessState(context.Context, string, string) (int64, int64, error) {
	return 1, 1, nil
}

func (wiringEpoch) Revision(context.Context, string) (int64, error) { return 1, nil }

type wiringObserver struct{}

func (wiringObserver) IncCounter(context.Context, string, float64, ...appcache.Label) {
}

func (wiringObserver) SetGauge(context.Context, string, float64, ...appcache.Label) {}

func (wiringObserver) ObserveHistogram(context.Context, string, float64, ...appcache.Label) {
}

func TestCacheStoreWiringInjectsDeployedObserver(t *testing.T) {
	observer := wiringObserver{}
	epoch := wiringEpoch{}
	cfg := hostconfig.RuntimeConfig{
		ExecutionProfile:  hostconfig.Full,
		ResilienceProfile: hostconfig.Standalone,
		FileReadPolicies:  map[hostconfig.FileClass]hostconfig.FileReadPolicy{hostconfig.FileCritical: {Mode: hostconfig.DrainActive, MaxLifetime: time.Minute}, hostconfig.FileRebuildable: {Mode: hostconfig.DrainActive, MaxLifetime: time.Minute}, hostconfig.FileEphemeral: {Mode: hostconfig.DrainActive, MaxLifetime: time.Minute}},
		CacheEnabled:      true,
		CacheObserver:     observer,
		CacheStore: appcache.StoreConfig{
			BytesMaxBytes: 1 << 20, MetadataMaxBytes: 1 << 20, MaxObjectBytes: 1 << 16,
			BytesTTL: time.Minute, MetadataTTL: time.Minute,
			Shards: 4, PromotionInterval: 1,
			CoalesceEnabled: true, CoalesceMaxWaiters: 8, CoalesceTimeout: time.Second,
			AccessMaxEntries: 64, AccessMaxBytes: 1 << 16, AccessTTL: time.Minute,
			InvalidationBatchSize: 8, InvalidationBatchWindow: 10 * time.Millisecond,
		},
	}
	storeConfig := bootstrap.CacheStoreConfig(cfg, epoch)
	if storeConfig.Observer == nil {
		t.Fatal("runtime observer was not injected into the production cache store")
	}
	if storeConfig.Epoch == nil {
		t.Fatal("runtime epoch source was not injected into the production cache store")
	}
	if storeConfig.CacheFactory == nil {
		t.Fatal("runtime cache factory was not injected into the production cache store")
	}
	if err := storeConfig.Validate(); err != nil {
		t.Fatalf("wired store configuration is invalid: %v", err)
	}
	store, err := appcache.NewStore(storeConfig)
	if err != nil {
		t.Fatalf("wired store cannot be constructed: %v", err)
	}
	if store == nil {
		t.Fatal("wired store is nil")
	}

	missing := cfg
	missing.CacheObserver = nil
	if err := bootstrap.CacheStoreConfig(missing, epoch).Validate(); err == nil {
		t.Fatal("missing runtime observer was silently accepted")
	}
}

func validCacheEnabledRuntimeConfig(observer appcache.Observer) hostconfig.RuntimeConfig {
	return hostconfig.RuntimeConfig{
		ExecutionProfile:  hostconfig.Full,
		ResilienceProfile: hostconfig.Standalone,
		FileReadPolicies:  map[hostconfig.FileClass]hostconfig.FileReadPolicy{hostconfig.FileCritical: {Mode: hostconfig.DrainActive, MaxLifetime: time.Minute}, hostconfig.FileRebuildable: {Mode: hostconfig.DrainActive, MaxLifetime: time.Minute}, hostconfig.FileEphemeral: {Mode: hostconfig.DrainActive, MaxLifetime: time.Minute}},
		Resources:         hostconfig.ResourceConfig{Total: 3, PinnedConnections: 1, Critical: hostconfig.ResourceLane{MaxConcurrent: 3, Reserved: 1, Queue: 32, Wait: time.Second}, Interactive: hostconfig.ResourceLane{MaxConcurrent: 3, Reserved: 1, Queue: 64, Wait: time.Second}, Background: hostconfig.ResourceLane{MaxConcurrent: 2, Queue: 16, Wait: time.Second}},
		Database: hostconfig.DatabaseConfig{PrimaryMode: hostconfig.StablePrimary, Type: hostconfig.DatabaseTypePostgres,
			URL:            "postgres://runtime:secret@127.0.0.1:5432/zubrium_core_qa_unit",
			MaxConnections: 32,
		},
		MigrationDatabaseURL: "postgres://migrator:secret@127.0.0.1:5432/zubrium_core_qa_unit",
		AtlasBinary:          "atlas",
		MigrationLockTimeout: time.Second,
		AccessGroups:         map[string]access.Level{"content": access.LevelWrite},
		CacheEnabled:         true,
		CacheObserver:        observer,
		CacheStore: appcache.StoreConfig{
			BytesMaxBytes: 1 << 20, MetadataMaxBytes: 1 << 20, MaxObjectBytes: 1 << 16,
			BytesTTL: time.Minute, MetadataTTL: time.Minute,
			Shards: 4, PromotionInterval: 1,
			CoalesceEnabled: true, CoalesceMaxWaiters: 8, CoalesceTimeout: time.Second,
			AccessMaxEntries: 64, AccessMaxBytes: 1 << 16, AccessTTL: time.Minute,
			InvalidationBatchSize: 8, InvalidationBatchWindow: 10 * time.Millisecond,
		},
		Warmup: appcache.Config{
			Enabled: true, Mode: appcache.ModeStrict,
			Timeout: 30 * time.Second, PerKeyTimeout: 5 * time.Second,
			Concurrency: 2, MaxKeys: 10,
			Retry:   appcache.Retry{Attempts: 1, Backoff: 10 * time.Millisecond},
			Sources: appcache.Sources{PublishedArtifacts: true},
			Targets: appcache.Targets{Metadata: true},
		},
		MaxMetadataBytes:         1 << 16,
		MaxObjectBytes:           1 << 20,
		MaxCachedObjectBytes:     512,
		MaintenanceInterval:      time.Minute,
		MaintenanceTimeout:       time.Second,
		PendingTTL:               time.Hour,
		MaintenanceBatchSize:     10,
		EphemeralSessionCapacity: 1024, SessionRenewInterval: time.Minute, SessionIdleTTL: 8 * time.Hour,
		SessionAbsoluteTTL: 24 * time.Hour,
		ModuleData: ModuleDataLimits{MaxEphemeralRecords: 1024, MaxEphemeralBytes: 64 << 20,
			MaxPayloadBytes: 1 << 20, MaxIndexBytes: 1 << 16, MaxBatchBytes: 8 << 20,
			MaxPageBytes: 4 << 20, MaxSelectors: 16, MaxSelectorValues: 64,
			MaxPageSize: 100, MaxBatchOperations: 64,
		},
	}
}

func TestValidateRuntimeConfigDefersInternalCacheDependencies(t *testing.T) {
	cfg := validCacheEnabledRuntimeConfig(wiringObserver{})
	if err := cfg.Validate(); err != nil {
		t.Fatalf("operator configuration with internally injected dependencies was rejected: %v", err)
	}
	cfg.CacheObserver = nil
	if err := cfg.ValidateSettings(); err != nil {
		t.Fatalf("host observer required before composition: %v", err)
	}
	invalid := cfg
	invalid.Database.MaxConnections = 0
	if err := invalid.ValidateSettings(); err == nil {
		t.Fatal("invalid DB limits passed preflight")
	}
	if err := cfg.Validate(); err == nil {
		t.Fatal("runtime configuration without a cache observer was accepted")
	}
}

func TestRuntimeSQLAndPinnedConnectionBudgets(t *testing.T) {
	for _, tc := range []struct {
		name        string
		pinned      int
		connections int32
		valid       bool
	}{
		{"missing pinned limit", 0, 5, false},
		{"insufficient physical connections", 2, 5, false},
		{"exact capacity with postgres listener", 1, 5, true},
		{"additional capacity", 2, 6, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validCacheEnabledRuntimeConfig(wiringObserver{})
			cfg.Resources.PinnedConnections = tc.pinned
			cfg.Database.MaxConnections = tc.connections
			if err := cfg.ValidateSettings(); (err == nil) != tc.valid {
				t.Fatalf("valid=%v: %v", tc.valid, err)
			}
		})
	}
}
