package presentation

import (
	"crypto/tls"
	"crypto/x509"
	"time"

	"github.com/Zubrium/core/v3/application/measurements"
	"github.com/Zubrium/core/v3/presentation/measurementhttp"
)

type BalanceMeasurementPolicy = measurements.MeasurementPolicy
type BalanceMeasurementResource = measurements.Resource
type BalanceMeasurementResources = measurements.ResourceMap
type BalanceMeasurementRule = measurements.MeasurementRule

// BalanceMeasurementConfig binds a measured source to an explicit policy.
// The remote source must independently validate physical measurements.
type BalanceMeasurementConfig struct {
	Endpoint, ServerName                                 string
	Roots                                                *x509.CertPool
	Certificate                                          tls.Certificate
	Timeout                                              time.Duration
	MaxBytes                                             int64
	MaxConnections, MaxShards, MaxSamples, MaxPartitions int
	Policy                                               BalanceMeasurementPolicy
}

// BalanceMeasurements validates the source identity, units, resources,
// measurement methods, windows and error bounds before planning.
type BalanceMeasurements struct {
	*measurements.VerifiedSource
	client *measurementhttp.MeasuredClient
}

func NewBalanceMeasurements(cfg BalanceMeasurementConfig) (*BalanceMeasurements, error) {
	client, err := measurementhttp.NewMeasuredClient(measurementhttp.ClientConfig{
		Endpoint: cfg.Endpoint, ServerName: cfg.ServerName, Roots: cfg.Roots,
		Certificate: cfg.Certificate, Timeout: cfg.Timeout, MaxBytes: cfg.MaxBytes,
		MaxConnections: cfg.MaxConnections,
	}, measurementhttp.SnapshotLimits{Shards: cfg.MaxShards, Samples: cfg.MaxSamples, Partitions: cfg.MaxPartitions}, cfg.Policy.MaxEvidence)
	if err != nil {
		return nil, err
	}
	source, err := measurements.NewVerifiedSource(client, cfg.Policy)
	if err != nil {
		client.Close()
		return nil, err
	}
	return &BalanceMeasurements{VerifiedSource: source, client: client}, nil
}

func (m *BalanceMeasurements) Close() {
	if m != nil && m.client != nil {
		m.client.Close()
	}
}
