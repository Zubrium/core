//go:build core_test_sources

package resiliencehttp

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"errors"
	"math/big"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/application/resilience"
	"github.com/Zubrium/core/v3/domain/topology"
)

type testAuthority func(context.Context, topology.Resource, [32]byte) (resilience.SignedPlacement, error)

func (f testAuthority) FetchPlacement(ctx context.Context, r topology.Resource, c [32]byte) (resilience.SignedPlacement, error) {
	return f(ctx, r, c)
}

type testPKI struct {
	roots                 *x509.CertPool
	server, client, other tls.Certificate
}

func makePKI(t *testing.T) testPKI {
	t.Helper()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	ca := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "disposable placement CA"},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour), IsCA: true, BasicConstraintsValid: true,
		KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature}
	raw, err := x509.CreateCertificate(rand.Reader, ca, ca, pub, key)
	if err != nil {
		t.Fatal(err)
	}
	ca, err = x509.ParseCertificate(raw)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(ca)
	issue := func(serial int64, usage x509.ExtKeyUsage, name string) tls.Certificate {
		t.Helper()
		pub, priv, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		cert := &x509.Certificate{SerialNumber: big.NewInt(serial), Subject: pkix.Name{CommonName: name},
			NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature,
			ExtKeyUsage: []x509.ExtKeyUsage{usage}}
		if usage == x509.ExtKeyUsageServerAuth {
			cert.DNSNames = []string{name}
		}
		der, err := x509.CreateCertificate(rand.Reader, cert, ca, pub, key)
		if err != nil {
			t.Fatal(err)
		}
		return tls.Certificate{Certificate: [][]byte{der, raw}, PrivateKey: priv}
	}
	return testPKI{roots, issue(2, x509.ExtKeyUsageServerAuth, "authority.test"),
		issue(3, x509.ExtKeyUsageClientAuth, "client"), issue(4, x509.ExtKeyUsageClientAuth, "other")}
}

func placementServer(t *testing.T, pki testPKI, source resilience.SignedPlacementSource, resource topology.Resource, concurrent int) *httptest.Server {
	t.Helper()
	peer := sha256.Sum256(pki.client.Certificate[0])
	handler, err := Handler(source, HandlerConfig{AllowedPeers: [][32]byte{peer}, Resources: []topology.Resource{resource},
		MaxRequestBytes: 2048, MaxResponseBytes: 8192, MaxConcurrent: concurrent})
	if err != nil {
		t.Fatal(err)
	}
	s := httptest.NewUnstartedServer(handler)
	s.TLS = &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{pki.server},
		ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: pki.roots}
	s.StartTLS()
	t.Cleanup(s.Close)
	return s
}

func placementClient(t *testing.T, server *httptest.Server, pki testPKI, cert tls.Certificate, name string, max int64) *Client {
	t.Helper()
	c, err := NewClient(ClientConfig{Endpoint: server.URL, ServerName: name, Roots: pki.roots,
		Certificate: cert, Timeout: 3 * time.Second, MaxResponseBytes: max, MaxConnections: 2})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c
}

func TestPlacementTransportVerifiedAuthority(t *testing.T) {
	pki := makePKI(t)
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	resource := topology.Resource{Kind: "database", ID: "qa", Identity: "digest"}
	now := time.Now().UTC()
	var calls atomic.Int64
	authority := testAuthority(func(ctx context.Context, r topology.Resource, challenge [32]byte) (resilience.SignedPlacement, error) {
		calls.Add(1)
		proof := topology.PlacementProof{Resource: r, Generation: 1, ValidUntil: now.Add(time.Minute), WriteFenced: true,
			Copies: []topology.Copy{{Disk: "a", Node: "one", Zone: "east", Durable: true, Synchronous: true},
				{Disk: "b", Node: "two", Zone: "west", Durable: true, Synchronous: true}}}
		payload, err := json.Marshal(resilience.PlacementStatement{Format: resilience.PlacementStatementFormat, Challenge: challenge[:], Proof: proof})
		if err != nil {
			return resilience.SignedPlacement{}, err
		}
		return resilience.SignedPlacement{Payload: payload, Signature: ed25519.Sign(key, resilience.PlacementSigningMessage(payload))}, nil
	})
	server := placementServer(t, pki, authority, resource, 2)
	client := placementClient(t, server, pki, pki.client, "authority.test", 8192)
	verifier, err := resilience.NewSignedVerifier(client, resilience.SignedVerifierConfig{PublicKey: pub, MaxPayloadBytes: 4096,
		MaxResources: 2, MaxConcurrent: 2, MaxValidity: 2 * time.Minute, Timeout: 3 * time.Second, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = resilience.Validate(t.Context(), topology.MultiZone, []topology.Resource{resource}, verifier, now); err != nil {
		t.Fatalf("signed placement: %v", err)
	}
	challenge := [32]byte{1}
	for _, tc := range []struct {
		name     string
		client   *Client
		resource topology.Resource
	}{
		{"untrusted client", placementClient(t, server, pki, pki.other, "authority.test", 8192), resource},
		{"wrong server name", placementClient(t, server, pki, pki.client, "wrong.test", 8192), resource},
		{"unregistered resource", client, topology.Resource{Kind: "database", ID: "other", Identity: "digest"}},
		{"response limit", placementClient(t, server, pki, pki.client, "authority.test", 16), resource},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := tc.client.FetchPlacement(t.Context(), tc.resource, challenge); !errors.Is(err, ErrTransport) {
				t.Fatalf("expected transport error, got %v", err)
			}
		})
	}
	if calls.Load() != 2 {
		t.Fatalf("unexpected authority calls %d", calls.Load())
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := client.FetchPlacement(ctx, resource, challenge); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation: %v", err)
	}
}

func TestPlacementTransportConcurrencyAndInvalidSignature(t *testing.T) {
	pki := makePKI(t)
	pub, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	resource := topology.Resource{Kind: "database", ID: "qa", Identity: "digest"}
	entered, unblock := make(chan struct{}), make(chan struct{})
	source := testAuthority(func(ctx context.Context, _ topology.Resource, _ [32]byte) (resilience.SignedPlacement, error) {
		close(entered)
		select {
		case <-ctx.Done():
			return resilience.SignedPlacement{}, ctx.Err()
		case <-unblock:
		}
		return resilience.SignedPlacement{Payload: []byte("{}"), Signature: make([]byte, ed25519.SignatureSize)}, nil
	})
	server := placementServer(t, pki, source, resource, 1)
	client := placementClient(t, server, pki, pki.client, "authority.test", 8192)
	verifier, err := resilience.NewSignedVerifier(client, resilience.SignedVerifierConfig{PublicKey: pub, MaxPayloadBytes: 4096,
		MaxResources: 1, MaxConcurrent: 2, MaxValidity: time.Minute, Timeout: 3 * time.Second, Now: time.Now})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { _, err := verifier.VerifyPlacement(t.Context(), resource); done <- err }()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("authority not reached")
	}
	_, err = client.FetchPlacement(t.Context(), resource, [32]byte{2})
	if !errors.Is(err, ErrTransport) {
		t.Fatalf("expected bounded concurrency failure: %v", err)
	}
	close(unblock)
	if err = <-done; !errors.Is(err, topology.ErrPlacementProof) {
		t.Fatalf("forged signature accepted: %v", err)
	}
}
