package presentation

import (
	"crypto/ed25519"
	"crypto/tls"
	"crypto/x509"
	"time"

	"github.com/Zubrium/core/v3/application/resilience"
	"github.com/Zubrium/core/v3/presentation/resiliencehttp"
)

// PlacementAuthorityConfig binds a mutually authenticated authority to its
// independent statement-signing key and explicit transport and verification limits.
type PlacementAuthorityConfig struct {
	Endpoint, ServerName                         string
	Roots                                        *x509.CertPool
	Certificate                                  tls.Certificate
	SigningKey                                   ed25519.PublicKey
	Timeout, MaxValidity                         time.Duration
	MaxResponseBytes                             int64
	MaxPayloadBytes, MaxResources, MaxConcurrent int
}

// PlacementAuthority verifies fresh, challenge-bound physical placement proofs.
// Close it after the Runtime has stopped.
type PlacementAuthority struct {
	*resilience.SignedVerifier
	transport *resiliencehttp.Client
}

func NewPlacementAuthority(cfg PlacementAuthorityConfig) (*PlacementAuthority, error) {
	transport, err := resiliencehttp.NewClient(resiliencehttp.ClientConfig{
		Endpoint: cfg.Endpoint, ServerName: cfg.ServerName, Roots: cfg.Roots,
		Certificate: cfg.Certificate, Timeout: cfg.Timeout,
		MaxResponseBytes: cfg.MaxResponseBytes, MaxConnections: cfg.MaxConcurrent,
	})
	if err != nil {
		return nil, err
	}
	verifier, err := resilience.NewSignedVerifier(transport, resilience.SignedVerifierConfig{
		PublicKey: cfg.SigningKey, MaxPayloadBytes: cfg.MaxPayloadBytes,
		MaxResources: cfg.MaxResources, MaxConcurrent: cfg.MaxConcurrent,
		MaxValidity: cfg.MaxValidity, Timeout: cfg.Timeout, Now: time.Now,
	})
	if err != nil {
		transport.Close()
		return nil, err
	}
	return &PlacementAuthority{SignedVerifier: verifier, transport: transport}, nil
}

func (a *PlacementAuthority) Close() {
	if a != nil && a.transport != nil {
		a.transport.Close()
	}
}
