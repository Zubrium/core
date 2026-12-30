package config

import (
	"time"

	"github.com/Zubrium/core/v3/application/measurements"
)

type BalanceMeasuredSnapshot = measurements.MeasuredSnapshot
type BalanceMeasurementEvidence = measurements.Evidence
type BalanceMeasuredSource = measurements.MeasuredSource
type BalanceActivitySource = measurements.ActivitySource
type BalanceActivityParticipant = measurements.Participant
type BalanceActivityReport = measurements.ActivityReport
type BalanceActivityRates = measurements.ActivityRates
type BalanceActivityPartition = measurements.Partition
type BalanceActivityParticipantSource = measurements.ParticipantSource
type BalanceActivityRecorder = measurements.AttemptRecorder
type CompositeBalanceConfig = measurements.CompositeConfig
type BalanceSource = measurements.VerifiedSource

const (
	RoutedRequestsMethod = measurements.RoutedRequestsMethod
	RoutedLatencyMethod  = measurements.RoutedLatencyMethod
)

func NewBalanceActivityRecorder(width time.Duration, buckets, maxSeries int) (*BalanceActivityRecorder, error) {
	return measurements.NewAttemptRecorder(width, buckets, maxSeries)
}

func LocalBalanceActivitySource(participant BalanceActivityParticipant, recorder *BalanceActivityRecorder) BalanceActivitySource {
	return measurements.LocalSource{Participant: participant, Recorder: recorder}
}

func BalanceMetricUnit(metric BalanceMetric) string { return measurements.MetricUnit(metric) }

// NewCompositeBalanceMeasurements requires a trusted physical adapter for
// CPU, memory, data size, I/O, lock wait and queue measurements.
func NewCompositeBalanceMeasurements(cfg CompositeBalanceConfig) (*BalanceSource, error) {
	return measurements.NewCompositeSource(cfg)
}
