package config

import (
	"context"
	"errors"
	appaccess "github.com/Zubrium/core/v3/application/access"
	"github.com/Zubrium/core/v3/application/balancing"
	"github.com/Zubrium/core/v3/application/routing"
	"github.com/Zubrium/core/v3/domain/topology"
	"path/filepath"
	"reflect"
	"strings"
	"time"
)

type ShardConfig struct {
	ID                   string
	Database             DatabaseConfig
	MigrationDatabaseURL string
}

type MigrationWorkerConfig struct {
	Concurrency, PageRows, PageBytes, StepsPerTask int
	LeaseDuration, TaskTimeout, PollInterval       time.Duration
}

type ShardingAccess struct {
	Monitoring, Shards, Balancing, Resources, Coordinator, Audit string
}

// ShardResolver resolves operator-approved resources without exposing credentials to callers.
type ShardResolver interface {
	ResolveShard(context.Context, string) (ShardConfig, error)
}

// AutoSQLiteConfig permits creation only in a private, pre-existing directory.
// Each slot has a fixed name and is created exclusively.
type AutoSQLiteConfig struct {
	Directory    string
	MaxShards    int
	MinFreeBytes uint64
}
type DynamicShardsConfig struct {
	AutoSQLite   *AutoSQLiteConfig
	Resolver     ShardResolver `json:"-"`
	SyncInterval time.Duration
}

type ShardingConfig struct {
	OperationObserver     routing.OperationObserver `json:"-"`
	Dynamic               *DynamicShardsConfig
	Access                ShardingAccess
	MigrationWorker       MigrationWorkerConfig
	MaxJournalChangeBytes int
	SystemID              string
	Shards                []ShardConfig
	Assignments           []PartitionAssignment
	AutoBalance           *AutoBalanceConfig
}

// AutoBalance enables operator-approved automatic migrations. Measurements
// must come from a trusted adapter, never from an HTTP request.
type AutoBalanceConfig struct {
	Interval     time.Duration
	Scopes       []balancing.Scope
	Measurements balancing.Measurements `json:"-"`
}

func (cfg RuntimeConfig) validateShards(requireObserver bool) error {
	s := cfg.Sharding
	if s == nil {
		return nil
	}
	groups := []string{s.Access.Monitoring, s.Access.Shards, s.Access.Balancing, s.Access.Resources, s.Access.Coordinator, s.Access.Audit}
	seenGroups := map[string]bool{}
	for _, g := range groups {
		if !appaccess.ValidGroupKey(g) || seenGroups[g] {
			return errors.New("invalid or duplicate sharding access group")
		}
		if _, ok := cfg.AccessGroups[g]; !ok {
			return errors.New("sharding access group is not registered")
		}
		seenGroups[g] = true
	}
	w := s.MigrationWorker
	if w.Concurrency < 1 || w.Concurrency > 256 || w.PageRows < 1 || w.PageRows > 1000 || w.PageBytes < s.MaxJournalChangeBytes || w.StepsPerTask < 1 || w.LeaseDuration < 3*time.Second || w.LeaseDuration > time.Hour || w.TaskTimeout <= 0 || w.TaskTimeout > 24*time.Hour || w.PollInterval <= 0 || w.PollInterval >= w.LeaseDuration {
		return errors.New("invalid partition migration worker configuration")
	}
	if s.MaxJournalChangeBytes <= 0 || !topology.ValidShardID(s.SystemID) || len(s.Assignments) == 0 {
		return errors.New("invalid system shard or missing assignments")
	}
	ids := map[string]bool{s.SystemID: true}
	endpoint := func(d DatabaseConfig) string {
		if d.Type == DatabaseTypeSQLite {
			return d.SQLitePath
		}
		return d.URL
	}
	seen := map[string]bool{endpoint(cfg.Database): true}
	for _, shard := range s.Shards {
		if shard.Database.Type != cfg.Database.Type || !topology.ValidShardID(shard.ID) || ids[shard.ID] || seen[endpoint(shard.Database)] {
			return errors.New("duplicate or incompatible physical shard")
		}
		ids[shard.ID] = true
		seen[endpoint(shard.Database)] = true
		if err := cfg.ForShard(shard).validate(requireObserver); err != nil {
			return err
		}
	}
	assigned := make(map[[2]string]bool)
	for _, a := range s.Assignments {
		key := [2]string{a.ModuleID, a.Namespace}
		if a.ModuleID == "" || a.Namespace == "" || assigned[key] || !a.Policy.Valid() {
			return errors.New("invalid or duplicate namespace assignment")
		}
		assigned[key] = true
		if a.Initialize && len(a.InitialOwners) != int(a.Policy.Partitions) || !a.Initialize && len(a.InitialOwners) != 0 {
			return errors.New("initial owners required only when initializing a partition map")
		}
		for _, owner := range a.InitialOwners {
			if !ids[owner] {
				return errors.New("initial owner must be a configured shard")
			}
		}
	}
	if d := s.Dynamic; d != nil && ((d.Resolver == nil && d.AutoSQLite == nil) || d.SyncInterval <= 0 || (d.Resolver != nil && reflect.ValueOf(d.Resolver).Kind() == reflect.Pointer && reflect.ValueOf(d.Resolver).IsNil())) {
		return errors.New("invalid dynamic shard configuration")
	}
	if d := s.Dynamic; d != nil && d.AutoSQLite != nil {
		a := d.AutoSQLite
		if cfg.Database.Type != DatabaseTypeSQLite || !filepath.IsAbs(a.Directory) || filepath.Clean(a.Directory) != a.Directory || a.Directory == string(filepath.Separator) || a.MaxShards < 1 || a.MaxShards > 1024 || s.AutoBalance == nil {
			return errors.New("invalid automatic SQLite shard configuration")
		}
		for id := range ids {
			if strings.HasPrefix(id, "autosqlite-") {
				return errors.New("reserved automatic shard ID")
			}
		}
	}
	if b := s.AutoBalance; b != nil {
		if b.Interval <= 0 || len(b.Scopes) == 0 || b.Measurements == nil ||
			(reflect.ValueOf(b.Measurements).Kind() == reflect.Pointer && reflect.ValueOf(b.Measurements).IsNil()) {
			return errors.New("invalid automatic balancing configuration")
		}
		seenScopes := map[[2]string]bool{}
		for _, scope := range b.Scopes {
			key := [2]string{scope.Module, scope.Namespace}
			found := false
			for _, a := range s.Assignments {
				if a.ModuleID == scope.Module && a.Namespace == scope.Namespace {
					found = true
					break
				}
			}
			if !found || seenScopes[key] {
				return errors.New("invalid or duplicate balancing scope")
			}
			if _, err := balancing.Plan(time.Now(), scope.Policy, nil, nil, nil); err != nil {
				return err
			}
			seenScopes[key] = true
		}
	}
	return nil
}

func (cfg RuntimeConfig) ForShard(shard ShardConfig) RuntimeConfig {
	cfg.Sharding = nil
	cfg.Database = shard.Database
	cfg.MigrationDatabaseURL = shard.MigrationDatabaseURL
	return cfg
}

type PartitionAssignment = topology.Assignment

// Host-side measurement adapters use these types without coupling to the planner.
type BalanceScope = balancing.Scope
type BalanceMetric = balancing.Metric
type BalanceMetricMask = balancing.MetricMask
type BalanceVector = balancing.Vector

const (
	BalanceRequests   = balancing.Requests
	BalanceCPU        = balancing.CPU
	BalanceMemory     = balancing.Memory
	BalanceDataBytes  = balancing.DataBytes
	BalanceDiskIO     = balancing.DiskIO
	BalanceLatency    = balancing.Latency
	BalanceLockWait   = balancing.LockWait
	BalanceQueue      = balancing.Queue
	BalanceAllMetrics = balancing.AllMetrics
)

type BalancePolicy = balancing.Config
type BalanceSnapshot = balancing.Snapshot
type BalanceSample = balancing.Sample
type BalanceShard = balancing.Shard
type BalancePartition = balancing.Partition

var ErrStaleMap = topology.ErrStaleMap
var ErrInvalidMap = topology.ErrInvalidMap
var ErrMigrationState = topology.ErrMigrationState
var ErrPlacementProof = topology.ErrPlacementProof
