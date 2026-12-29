//go:build core_test_sources

package measurementhttp

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"io"
	"log"
	"math/big"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/application/balancing"
	"github.com/Zubrium/core/v3/application/measurements"
)

type testAuthority struct {
	cert  *x509.Certificate
	key   *ecdsa.PrivateKey
	roots *x509.CertPool
}

func newAuthority(t *testing.T) testAuthority {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	template := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test authority"}, NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(cert)
	return testAuthority{cert, key, roots}
}

func (a testAuthority) issue(t *testing.T, serial int64, usage x509.ExtKeyUsage, name string) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	template := &x509.Certificate{SerialNumber: big.NewInt(serial), Subject: pkix.Name{CommonName: name}, DNSNames: []string{name}, NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{usage}}
	der, err := x509.CreateCertificate(rand.Reader, template, a.cert, &key.PublicKey, a.key)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

type fixedActivity struct{ participant measurements.Participant }

func (s fixedActivity) ReadActivity(_ context.Context, from, to time.Time) (measurements.ActivityReport, error) {
	var v balancing.Vector
	v[balancing.Requests], v[balancing.Latency] = 2, .5
	p := measurements.Partition{Module: "m", Namespace: "n", Shard: "s", ID: 1, Generation: 1}
	return measurements.ActivityReport{Participant: s.participant, From: from, To: to, Rates: measurements.ActivityRates{Shards: map[string]balancing.Vector{"s": v}, Partitions: map[measurements.Partition]balancing.Vector{p: v}}}, nil
}

type blockingActivity struct {
	entered chan struct{}
	release chan struct{}
}

func (s blockingActivity) ReadActivity(ctx context.Context, from, to time.Time) (measurements.ActivityReport, error) {
	close(s.entered)
	select {
	case <-s.release:
		return (fixedActivity{measurements.Participant{ID: "runtime", Incarnation: "boot"}}).ReadActivity(ctx, from, to)
	case <-ctx.Done():
		return measurements.ActivityReport{}, ctx.Err()
	}
}

func TestMutualTLSActivityTransport(t *testing.T) {
	ca := newAuthority(t)
	serverCert := ca.issue(t, 2, x509.ExtKeyUsageServerAuth, "metrics.test")
	clientCert := ca.issue(t, 3, x509.ExtKeyUsageClientAuth, "allowed.test")
	otherCert := ca.issue(t, 4, x509.ExtKeyUsageClientAuth, "other.test")
	foreign := newAuthority(t)
	foreignCert := foreign.issue(t, 2, x509.ExtKeyUsageClientAuth, "foreign.test")
	participant := measurements.Participant{ID: "runtime", Incarnation: "boot"}
	handler, err := Handler(fixedActivity{participant}, [][32]byte{sha256.Sum256(clientCert.Certificate[0])}, 4096, 10, 2)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewUnstartedServer(handler)
	server.Config.ErrorLog = log.New(io.Discard, "", 0)
	server.TLS = &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{serverCert}, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: ca.roots}
	server.StartTLS()
	defer server.Close()
	cfg := ClientConfig{Endpoint: server.URL, ServerName: "metrics.test", Roots: ca.roots, Certificate: clientCert, Timeout: 3 * time.Second, MaxBytes: 4096, MaxSeries: 10, MaxConnections: 2}
	from, to := time.Unix(100, 0), time.Unix(101, 0)
	client, err := NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	report, err := client.ReadActivity(t.Context(), from, to)
	if err != nil || report.Participant != participant || len(report.Rates.Partitions) != 1 {
		t.Fatalf("report=%+v error=%v", report, err)
	}
	for _, cert := range []tls.Certificate{otherCert, foreignCert} {
		cfg.Certificate = cert
		rejected, e := NewClient(cfg)
		if e != nil {
			t.Fatal(e)
		}
		_, e = rejected.ReadActivity(t.Context(), from, to)
		rejected.Close()
		if !errors.Is(e, ErrTransport) {
			t.Fatalf("unauthorized peer accepted: %v", e)
		}
	}
	for _, invalid := range []ClientConfig{
		{Endpoint: server.URL, ServerName: "wrong.test", Roots: ca.roots, Certificate: clientCert, Timeout: time.Second, MaxBytes: 4096, MaxSeries: 10, MaxConnections: 1},
		{Endpoint: server.URL, ServerName: "metrics.test", Roots: foreign.roots, Certificate: clientCert, Timeout: time.Second, MaxBytes: 4096, MaxSeries: 10, MaxConnections: 1},
	} {
		rejected, e := NewClient(invalid)
		if e != nil {
			t.Fatal(e)
		}
		_, e = rejected.ReadActivity(t.Context(), from, to)
		rejected.Close()
		if !errors.Is(e, ErrTransport) {
			t.Fatalf("untrusted server accepted: %v", e)
		}
	}
	cfg.Certificate, cfg.MaxBytes = clientCert, 8
	small, err := NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer small.Close()
	if _, err = small.ReadActivity(t.Context(), from, to); !errors.Is(err, ErrTransport) {
		t.Fatal("oversized response accepted")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err = client.ReadActivity(ctx, from, to); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/", nil)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	if w.Code != http.StatusUnauthorized {
		t.Fatal("plaintext request accepted")
	}
}

func TestMutualTLSActivityConcurrencyLimit(t *testing.T) {
	ca := newAuthority(t)
	serverCert := ca.issue(t, 2, x509.ExtKeyUsageServerAuth, "metrics.test")
	clientCert := ca.issue(t, 3, x509.ExtKeyUsageClientAuth, "allowed.test")
	source := blockingActivity{entered: make(chan struct{}), release: make(chan struct{})}
	handler, err := Handler(source, [][32]byte{sha256.Sum256(clientCert.Certificate[0])}, 4096, 10, 1)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewUnstartedServer(handler)
	server.Config.ErrorLog = log.New(io.Discard, "", 0)
	server.TLS = &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{serverCert}, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: ca.roots}
	server.StartTLS()
	defer server.Close()
	client, err := NewClient(ClientConfig{Endpoint: server.URL, ServerName: "metrics.test", Roots: ca.roots, Certificate: clientCert, Timeout: 3 * time.Second, MaxBytes: 4096, MaxSeries: 10, MaxConnections: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	from, to := time.Unix(100, 0), time.Unix(101, 0)
	done := make(chan error, 1)
	go func() { _, e := client.ReadActivity(ctx, from, to); done <- e }()
	select {
	case <-source.entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if _, err = client.ReadActivity(ctx, from, to); !errors.Is(err, ErrTransport) {
		t.Fatalf("concurrent request accepted: %v", err)
	}
	close(source.release)
	if err = <-done; err != nil {
		t.Fatal(err)
	}
}
