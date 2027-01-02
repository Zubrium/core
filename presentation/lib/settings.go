package lib

import (
	"github.com/Zubrium/core/v3/presentation/lib/config"
)

type ShardingConfig = config.ShardingConfig
type ShardingAccess = config.ShardingAccess
type MigrationWorkerConfig = config.MigrationWorkerConfig
type DynamicShardsConfig = config.DynamicShardsConfig
type AutoSQLiteConfig = config.AutoSQLiteConfig
type ShardResolver = config.ShardResolver
type AutoBalanceConfig = config.AutoBalanceConfig
type ShardConfig = config.ShardConfig
type PartitionAssignment = config.PartitionAssignment

type RuntimeConfig = config.RuntimeConfig
type ExecutionProfile = config.ExecutionProfile
type ResilienceProfile = config.ResilienceProfile
type PlacementVerifier = config.PlacementVerifier
type PlacementResource = config.PlacementResource
type PlacementProof = config.PlacementProof
type PlacementCopy = config.PlacementCopy

const (
	Full        = config.Full
	Gateway     = config.Gateway
	Worker      = config.Worker
	Maintenance = config.Maintenance
	Standalone  = config.Standalone
	MultiDisk   = config.MultiDisk
	MultiNode   = config.MultiNode
	MultiZone   = config.MultiZone
)

type FileReadPolicy = config.FileReadPolicy
type FileClass = config.FileClass

const (
	FileCritical    = config.FileCritical
	FileRebuildable = config.FileRebuildable
	FileEphemeral   = config.FileEphemeral
)

const RevokeActive = config.RevokeActive
const DrainActive = config.DrainActive

type DatabaseConfig = config.DatabaseConfig
type PrimaryMode = config.PrimaryMode
type PrimaryResolver = config.PrimaryResolver
type PrimaryResource = config.PrimaryResource
type ReplicaVerifier = config.ReplicaVerifier
type ReadReplicaConfig = config.ReadReplicaConfig
type PrimaryLease = config.PrimaryLease

const (
	LocalPrimary   = config.LocalPrimary
	StablePrimary  = config.StablePrimary
	DynamicPrimary = config.DynamicPrimary
)

type ObjectStoreConfig = config.ObjectStoreConfig
type S3Config = config.S3Config
type CoordinatorRuntimeConfig = config.CoordinatorRuntimeConfig
type TelemetryObserver = config.TelemetryObserver
type TelemetryOperation = config.TelemetryOperation
type TelemetryOutcome = config.TelemetryOutcome
type TelemetryEvent = config.TelemetryEvent
type TelemetrySpan = config.TelemetrySpan
type ResourceConfig = config.ResourceConfig
type ResourceLane = config.ResourceLane

const TelemetryResourceCritical = config.TelemetryResourceCritical
const TelemetryResourceInteractive = config.TelemetryResourceInteractive
const TelemetryResourceBackground = config.TelemetryResourceBackground
const TelemetryCoordinatorStart = config.TelemetryCoordinatorStart
const TelemetryResourcePinnedCritical = config.TelemetryResourcePinnedCritical
const TelemetryResourcePinnedInteractive = config.TelemetryResourcePinnedInteractive
const TelemetryResourcePinnedBackground = config.TelemetryResourcePinnedBackground
const TelemetryResourceWriterCritical = config.TelemetryResourceWriterCritical
const TelemetryResourceWriterInteractive = config.TelemetryResourceWriterInteractive
const TelemetryResourceWriterBackground = config.TelemetryResourceWriterBackground
const TelemetrySuccess = config.TelemetrySuccess
const TelemetryOverloaded = config.TelemetryOverloaded
const TelemetryCancelled = config.TelemetryCancelled
const TelemetryFailed = config.TelemetryFailed
const TelemetryCoordinatorFatal = config.TelemetryCoordinatorFatal
const TelemetryCoordinatorAcknowledgementUnconfirmed = config.TelemetryCoordinatorAcknowledgementUnconfirmed
const MaxS3PutObjectBytes = config.MaxS3PutObjectBytes
const DatabaseTypePostgres = config.DatabaseTypePostgres
const DatabaseTypeSQLite = config.DatabaseTypeSQLite
const DatabaseTypeMariaDB = config.DatabaseTypeMariaDB
const MinRuntimeDatabaseConnections = config.MinRuntimeDatabaseConnections

type BalanceScope = config.BalanceScope
type BalanceMetric = config.BalanceMetric
type BalanceMetricMask = config.BalanceMetricMask
type BalanceVector = config.BalanceVector

const (
	BalanceRequests   = config.BalanceRequests
	BalanceCPU        = config.BalanceCPU
	BalanceMemory     = config.BalanceMemory
	BalanceDataBytes  = config.BalanceDataBytes
	BalanceDiskIO     = config.BalanceDiskIO
	BalanceLatency    = config.BalanceLatency
	BalanceLockWait   = config.BalanceLockWait
	BalanceQueue      = config.BalanceQueue
	BalanceAllMetrics = config.BalanceAllMetrics
)

type BalancePolicy = config.BalancePolicy
type BalanceSnapshot = config.BalanceSnapshot
type BalanceSample = config.BalanceSample
type BalanceShard = config.BalanceShard
type BalancePartition = config.BalancePartition

var ErrStaleMap = config.ErrStaleMap
var ErrInvalidMap = config.ErrInvalidMap
var ErrMigrationState = config.ErrMigrationState
var ErrPlacementProof = config.ErrPlacementProof
