package presentation

import "github.com/Zubrium/core/v3/presentation/config"

type PlacementAuthorityConfig = config.PlacementAuthorityConfig
type PlacementAuthority = config.PlacementAuthority

func NewPlacementAuthority(cfg PlacementAuthorityConfig) (*PlacementAuthority, error) {
	return config.NewPlacementAuthority(cfg)
}

type BalanceMeasurementPolicy = config.BalanceMeasurementPolicy
type BalanceMeasurementResource = config.BalanceMeasurementResource
type BalanceMeasurementResources = config.BalanceMeasurementResources
type BalanceMeasurementRule = config.BalanceMeasurementRule
type BalanceMeasurementConfig = config.BalanceMeasurementConfig
type BalanceMeasurements = config.BalanceMeasurements

func NewBalanceMeasurements(cfg BalanceMeasurementConfig) (*BalanceMeasurements, error) {
	return config.NewBalanceMeasurements(cfg)
}

// File replication settings are configured by the host. Core verifies the
// placement and minimum acknowledgement policy before accepting writes.
type FileBlockConfig = config.FileBlockConfig
type FileReplicationConfig = config.FileReplicationConfig
type FileReplicaPolicy = config.FileReplicaPolicy
type FileShardingConfig = config.FileShardingConfig
type FileReplicaTarget = config.FileReplicaTarget
type FileRepairWorkerConfig = config.FileRepairWorkerConfig
