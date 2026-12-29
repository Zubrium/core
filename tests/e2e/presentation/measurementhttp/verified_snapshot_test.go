//go:build core_test_sources

package measurementhttp

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"log"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/application/balancing"
	"github.com/Zubrium/core/v3/application/measurements"
)

type evidenceSource struct{ value measurements.MeasuredSnapshot }

func (s evidenceSource) ReadMeasured(ctx context.Context, _, _ string) (measurements.MeasuredSnapshot, error) {
	return s.value, ctx.Err()
}

func TestVerifiedSnapshotOverMutualTLS(t *testing.T) {
	snapshot := sampleSnapshot()
	policy := measurements.MeasurementPolicy{SourceID: "operator", Window: time.Second, MaxEvidence: 64,
		Resources: make(map[measurements.Resource]measurements.MeasurementRule), Shards: make(map[string]measurements.ResourceMap)}
	value := measurements.MeasuredSnapshot{SourceID: "operator", Module: "engine", Namespace: "records", Snapshot: snapshot}
	var resources measurements.ResourceMap
	at := snapshot.Samples[0].At
	for i := range snapshot.Shards[0].Capacity {
		metric := balancing.Metric(i)
		resources[i] = "resource"
		policy.Resources[measurements.Resource{Metric: metric, ID: "resource"}] = measurements.MeasurementRule{
			SampleMethod: "measured", DemandMethod: "calibrated", Capacity: 100, MaxSampleError: 1, MaxDemandError: 2,
		}
		value.Evidence = append(value.Evidence,
			measurements.Evidence{Shard: "system", Metric: metric, Resource: "resource", Unit: measurements.MetricUnit(metric), Method: "measured", From: at.Add(-time.Second), To: at, AbsoluteError: 1},
			measurements.Evidence{Shard: "system", Partition: 0, IsPartition: true, Metric: metric, Resource: "resource", Unit: measurements.MetricUnit(metric), Method: "calibrated", From: at.Add(-time.Second), To: at, AbsoluteError: 2, Conservative: true})
	}
	policy.Shards["system"] = resources
	source, err := measurements.NewVerifiedSource(evidenceSource{value}, policy)
	if err != nil {
		t.Fatal(err)
	}
	ca := newAuthority(t)
	serverCert := ca.issue(t, 2, x509.ExtKeyUsageServerAuth, "metrics.test")
	clientCert := ca.issue(t, 3, x509.ExtKeyUsageClientAuth, "allowed.test")
	limits := SnapshotLimits{Shards: 2, Samples: 10, Partitions: 10}
	handler, err := SnapshotHandler(source, [][32]byte{sha256.Sum256(clientCert.Certificate[0])}, 8192, limits, 1)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewUnstartedServer(handler)
	server.Config.ErrorLog = log.New(io.Discard, "", 0)
	server.TLS = &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{serverCert}, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: ca.roots}
	server.StartTLS()
	defer server.Close()
	client, err := NewSnapshotClient(ClientConfig{Endpoint: server.URL, ServerName: "metrics.test", Roots: ca.roots, Certificate: clientCert, Timeout: time.Second, MaxBytes: 8192, MaxConnections: 1}, limits)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if _, err = client.Snapshot(t.Context(), "engine", "records"); err != nil {
		t.Fatal(err)
	}
	if _, err = client.Snapshot(t.Context(), "other", "records"); !errors.Is(err, ErrTransport) {
		t.Fatalf("wrong module accepted: %v", err)
	}
}
