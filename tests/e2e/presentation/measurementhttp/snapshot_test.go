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
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/application/balancing"
)

type fixedSnapshot struct{ snapshot balancing.Snapshot }

func (s fixedSnapshot) Snapshot(ctx context.Context, module, namespace string) (balancing.Snapshot, error) {
	if err := ctx.Err(); err != nil {
		return balancing.Snapshot{}, err
	}
	if module != "engine" || namespace != "records" {
		return balancing.Snapshot{}, errors.New("unknown scope")
	}
	return s.snapshot, nil
}

func sampleSnapshot() balancing.Snapshot {
	shard := balancing.Shard{ID: "system"}
	var usage, demand balancing.Vector
	for i := range shard.Capacity {
		shard.Resources[i] = "resource"
		shard.Capacity[i], usage[i], demand[i] = 100, 30, 20
	}
	return balancing.Snapshot{Shards: []balancing.Shard{shard},
		Samples:    []balancing.Sample{{At: time.Unix(100, 0).UTC(), Shard: "system", Usage: usage, Present: balancing.AllMetrics}},
		Partitions: []balancing.Partition{{Namespace: "records", ID: 0, Owner: "system", Generation: 1, Demand: demand, Present: balancing.AllMetrics}}}
}

func TestMutualTLSSnapshotTransport(t *testing.T) {
	ca := newAuthority(t)
	serverCert := ca.issue(t, 2, x509.ExtKeyUsageServerAuth, "metrics.test")
	clientCert := ca.issue(t, 3, x509.ExtKeyUsageClientAuth, "allowed.test")
	otherCert := ca.issue(t, 4, x509.ExtKeyUsageClientAuth, "other.test")
	limits := SnapshotLimits{Shards: 2, Samples: 10, Partitions: 10}
	handler, err := SnapshotHandler(fixedSnapshot{sampleSnapshot()}, [][32]byte{sha256.Sum256(clientCert.Certificate[0])}, 8192, limits, 1)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewUnstartedServer(handler)
	server.Config.ErrorLog = log.New(io.Discard, "", 0)
	server.TLS = &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{serverCert}, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: ca.roots}
	server.StartTLS()
	defer server.Close()
	cfg := ClientConfig{Endpoint: server.URL, ServerName: "metrics.test", Roots: ca.roots, Certificate: clientCert, Timeout: 3 * time.Second, MaxBytes: 8192, MaxSeries: 10, MaxConnections: 2}
	client, err := NewSnapshotClient(cfg, limits)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	s, err := client.Snapshot(t.Context(), "engine", "records")
	if err != nil || len(s.Shards) != 1 || len(s.Samples) != 1 || len(s.Partitions) != 1 ||
		s.Partitions[0].Demand != sampleSnapshot().Partitions[0].Demand {
		t.Fatalf("snapshot=%+v err=%v", s, err)
	}
	if _, err = client.Snapshot(t.Context(), "engine", "other"); !errors.Is(err, ErrTransport) {
		t.Fatalf("wrong scope: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err = client.Snapshot(ctx, "engine", "records"); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation: %v", err)
	}
	cfg.Certificate = otherCert
	other, err := NewSnapshotClient(cfg, limits)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	if _, err = other.Snapshot(t.Context(), "engine", "records"); !errors.Is(err, ErrTransport) {
		t.Fatalf("unauthorized: %v", err)
	}
	req := httptest.NewRequest(http.MethodPost, "/", nil)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	if w.Code != http.StatusUnauthorized {
		t.Fatal("plaintext accepted")
	}
}

func TestSnapshotWireRejectsInvalidMeasurements(t *testing.T) {
	scope := snapshotRequest{"engine", "records"}
	limits := SnapshotLimits{Shards: 2, Samples: 10, Partitions: 10}
	cases := map[string]func(*snapshotResponse){
		"format":              func(r *snapshotResponse) { r.Format = "other" },
		"scope":               func(r *snapshotResponse) { r.Scope.Namespace = "other" },
		"short capacity":      func(r *snapshotResponse) { r.Shards[0].Capacity = r.Shards[0].Capacity[:1] },
		"missing resource":    func(r *snapshotResponse) { r.Shards[0].Resources[0] = "" },
		"missing metric":      func(r *snapshotResponse) { r.Samples[0].Present &^= 1 << balancing.CPU },
		"unknown shard":       func(r *snapshotResponse) { r.Samples[0].Shard = "other" },
		"negative demand":     func(r *snapshotResponse) { r.Partitions[0].Demand[0] = -1 },
		"duplicate partition": func(r *snapshotResponse) { r.Partitions = append(r.Partitions, r.Partitions[0]) },
		"wrong namespace":     func(r *snapshotResponse) { r.Partitions[0].Namespace = "other" },
		"unknown owner":       func(r *snapshotResponse) { r.Partitions[0].Owner = "other" },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			r := encodeSnapshot(scope, sampleSnapshot())
			mutate(&r)
			if _, err := r.snapshot(scope, limits); !errors.Is(err, ErrTransport) {
				t.Fatalf("accepted: %v", err)
			}
		})
	}
	r := encodeSnapshot(scope, sampleSnapshot())
	if _, err := r.snapshot(scope, SnapshotLimits{Shards: 1, Samples: 0, Partitions: 1}); !errors.Is(err, ErrTransport) {
		t.Fatal("invalid limits accepted")
	}
}
