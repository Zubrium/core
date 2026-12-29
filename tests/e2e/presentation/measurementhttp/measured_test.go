//go:build core_test_sources

package measurementhttp

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/application/balancing"
	"github.com/Zubrium/core/v3/application/measurements"
)

func TestMeasuredEvidenceOverMutualTLS(t *testing.T) {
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
			SampleMethod: "measured", DemandMethod: "calibrated", Capacity: 100, MaxSampleError: 1, MaxDemandError: 2}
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
	otherCert := ca.issue(t, 4, x509.ExtKeyUsageClientAuth, "other.test")
	limits := SnapshotLimits{Shards: 2, Samples: 10, Partitions: 10}
	handler, err := MeasuredHandler(source, MeasuredHandlerConfig{AllowedPeers: [][32]byte{sha256.Sum256(clientCert.Certificate[0])},
		Scopes: []MeasuredScope{{Module: "engine", Namespace: "records"}}, MaxBytes: 16384, Limits: limits, MaxEvidence: 64, Concurrency: 2})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewUnstartedServer(handler)
	server.Config.ErrorLog = log.New(io.Discard, "", 0)
	server.TLS = &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{serverCert},
		ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: ca.roots}
	server.StartTLS()
	defer server.Close()
	cfg := ClientConfig{Endpoint: server.URL, ServerName: "metrics.test", Roots: ca.roots, Certificate: clientCert,
		Timeout: time.Second, MaxBytes: 16384, MaxConnections: 2}
	client, err := NewMeasuredClient(cfg, limits, 64)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	verified, err := measurements.NewVerifiedSource(client, policy)
	if err != nil {
		t.Fatal(err)
	}
	got, err := verified.ReadMeasured(context.Background(), "engine", "records")
	if err != nil || len(got.Evidence) != len(value.Evidence) || len(got.Snapshot.Partitions) != 1 {
		t.Fatalf("verified evidence: %+v %v", got, err)
	}
	if _, err = verified.Snapshot(t.Context(), "other", "records"); !errors.Is(err, ErrTransport) {
		t.Fatalf("unregistered scope: %v", err)
	}
	// The receiving runtime must enforce its own policy even after server validation.
	otherPolicy := policy
	otherPolicy.SourceID = "different"
	other, err := measurements.NewVerifiedSource(client, otherPolicy)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = other.Snapshot(t.Context(), "engine", "records"); !errors.Is(err, measurements.ErrIncomplete) {
		t.Fatalf("wrong source identity: %v", err)
	}
	for _, tc := range []struct {
		name     string
		cert     tls.Certificate
		max      int64
		evidence int
	}{
		{"untrusted client", otherCert, 16384, 64}, {"response size", clientCert, 32, 64},
		{"evidence count", clientCert, 16384, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			options := cfg
			options.Certificate, options.MaxBytes = tc.cert, tc.max
			c, err := NewMeasuredClient(options, limits, tc.evidence)
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			if _, err = c.ReadMeasured(t.Context(), "engine", "records"); !errors.Is(err, ErrTransport) {
				t.Fatalf("expected transport error: %v", err)
			}
		})
	}
	// A TLS-authenticated endpoint can still send invalid evidence. The
	// receiving policy must reject it even if transport validation succeeds.
	forged := value
	forged.Evidence = append([]measurements.Evidence(nil), value.Evidence...)
	forged.Evidence[0].Method = "unverified"
	badServer := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		out := measuredResponse{measuredFormat, forged.SourceID, encodeSnapshot(snapshotRequest{"engine", "records"}, forged.Snapshot), forged.Evidence}
		_ = json.NewEncoder(w).Encode(out)
	}))
	badServer.Config.ErrorLog = log.New(io.Discard, "", 0)
	badServer.TLS = &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{serverCert},
		ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: ca.roots}
	badServer.StartTLS()
	defer badServer.Close()
	badCfg := cfg
	badCfg.Endpoint = badServer.URL
	badClient, err := NewMeasuredClient(badCfg, limits, 64)
	if err != nil {
		t.Fatal(err)
	}
	defer badClient.Close()
	badVerified, err := measurements.NewVerifiedSource(badClient, policy)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = badVerified.Snapshot(t.Context(), "engine", "records"); !errors.Is(err, measurements.ErrIncomplete) {
		t.Fatalf("forged measurement method accepted: %v", err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err = client.ReadMeasured(ctx, "engine", "records"); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation: %v", err)
	}
}
