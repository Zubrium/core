package config

import (
	"errors"
	"github.com/Zubrium/core/v3/domain/topology"
)

type ShardConfig struct {
	ID                   string
	Database             DatabaseConfig
	MigrationDatabaseURL string
}

type ShardingConfig struct {
	MaxJournalChangeBytes int
	SystemID              string
	Shards                []ShardConfig
	Assignments           []PartitionAssignment
}

func (cfg RuntimeConfig) validateShards() error {
	s := cfg.Sharding
	if s == nil {
		return nil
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
		if err := cfg.ForShard(shard).Validate(); err != nil {
			return err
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
