package presentation

import (
	"time"

	"github.com/Zubrium/core/v3/presentation/config"
)

type BalanceMeasuredSnapshot = config.BalanceMeasuredSnapshot
type BalanceMeasurementEvidence = config.BalanceMeasurementEvidence
type BalanceMeasuredSource = config.BalanceMeasuredSource
type BalanceActivitySource = config.BalanceActivitySource
type BalanceActivityParticipant = config.BalanceActivityParticipant
type BalanceActivityReport = config.BalanceActivityReport
type BalanceActivityRates = config.BalanceActivityRates
type BalanceActivityPartition = config.BalanceActivityPartition
type BalanceActivityParticipantSource = config.BalanceActivityParticipantSource
type BalanceActivityRecorder = config.BalanceActivityRecorder
type CompositeBalanceConfig = config.CompositeBalanceConfig
type BalanceSource = config.BalanceSource

const (
	RoutedRequestsMethod = config.RoutedRequestsMethod
	RoutedLatencyMethod  = config.RoutedLatencyMethod
)

func NewBalanceActivityRecorder(width time.Duration, buckets, maxSeries int) (*BalanceActivityRecorder, error) {
	return config.NewBalanceActivityRecorder(width, buckets, maxSeries)
}

func LocalBalanceActivitySource(participant BalanceActivityParticipant, recorder *BalanceActivityRecorder) BalanceActivitySource {
	return config.LocalBalanceActivitySource(participant, recorder)
}

func BalanceMetricUnit(metric BalanceMetric) string { return config.BalanceMetricUnit(metric) }

func NewCompositeBalanceMeasurements(cfg CompositeBalanceConfig) (*BalanceSource, error) {
	return config.NewCompositeBalanceMeasurements(cfg)
}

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
