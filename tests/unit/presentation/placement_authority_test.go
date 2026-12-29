//go:build core_test_sources

package presentation

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/application/resilience"
	"github.com/Zubrium/core/v3/domain/topology"
)

func TestPlacementAuthorityVerifiesMutualTLSAndSignedProof(t *testing.T) {
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	var corrupt atomic.Bool
	resource := PlacementResource{Kind: "database", ID: "system", Identity: "test"}
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil || len(r.TLS.PeerCertificates) == 0 {
			t.Error("missing client certificate")
			w.WriteHeader(401)
			return
		}
		var request struct {
			Resource  topology.Resource
			Challenge []byte
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil || request.Resource != resource {
			t.Error("invalid challenge")
			w.WriteHeader(400)
			return
		}
		payload, err := json.Marshal(resilience.PlacementStatement{Format: resilience.PlacementStatementFormat, Challenge: request.Challenge,
			Proof: topology.PlacementProof{Resource: resource, Generation: 1, ValidUntil: time.Now().Add(time.Minute), WriteFenced: true,
				Copies: []topology.Copy{{Disk: "a", Node: "n", Durable: true, Synchronous: true}, {Disk: "b", Node: "n", Durable: true, Synchronous: true}}}})
		if err != nil {
			t.Error(err)
			w.WriteHeader(500)
			return
		}
		signature := ed25519.Sign(private, resilience.PlacementSigningMessage(payload))
		if corrupt.Load() {
			signature[0] ^= 1
		}
		_ = json.NewEncoder(w).Encode(struct{ Payload, Signature []byte }{payload, signature})
	}))
	server.TLS = &tls.Config{MinVersion: tls.VersionTLS13, ClientAuth: tls.RequireAnyClientCert}
	server.StartTLS()
	defer server.Close()
	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	cfg := PlacementAuthorityConfig{Endpoint: server.URL, ServerName: "example.com", Roots: roots,
		Certificate: server.TLS.Certificates[0], SigningKey: public, Timeout: time.Second, MaxValidity: 2 * time.Minute,
		MaxResponseBytes: 8192, MaxPayloadBytes: 4096, MaxResources: 4, MaxConcurrent: 2}
	authority, err := NewPlacementAuthority(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer authority.Close()
	if _, err = authority.VerifyPlacement(context.Background(), resource); err != nil {
		t.Fatal(err)
	}
	corrupt.Store(true)
	if _, err = authority.VerifyPlacement(context.Background(), resource); err == nil {
		t.Fatal("accepted invalid signature")
	}
	cfg.SigningKey = nil
	if _, err = NewPlacementAuthority(cfg); err == nil {
		t.Fatal("accepted missing signing key")
	}
}
