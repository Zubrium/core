// Package resiliencehttp transports signed placement statements over a dedicated
// mutually authenticated TLS endpoint. It never issues placement claims.
package resiliencehttp

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"time"

	"github.com/Zubrium/core/v3/application/resilience"
	"github.com/Zubrium/core/v3/domain/topology"
)

var ErrTransport = errors.New("placement transport unavailable")

type request struct {
	Resource  topology.Resource `json:"resource"`
	Challenge []byte            `json:"challenge"`
}

type response struct {
	Payload   []byte `json:"payload"`
	Signature []byte `json:"signature"`
}

func validResource(r topology.Resource) bool {
	return r.Kind != "" && len(r.Kind) <= 64 && r.ID != "" && len(r.ID) <= 256 &&
		r.Identity != "" && len(r.Identity) <= 256
}

func decode(r io.Reader, limit int64, dst any) bool {
	if r == nil {
		return false
	}
	b, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil || int64(len(b)) > limit {
		return false
	}
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	return d.Decode(dst) == nil && d.Decode(new(any)) == io.EOF
}

// HandlerConfig defines the authority's explicit resource and client allowlists.
type HandlerConfig struct {
	AllowedPeers     [][32]byte
	Resources        []topology.Resource
	MaxRequestBytes  int64
	MaxResponseBytes int64
	MaxConcurrent    int
}

// Handler must be mounted on a TLS listener requiring verified client
// certificates. The injected source must independently verify placement.
func Handler(source resilience.SignedPlacementSource, cfg HandlerConfig) (http.Handler, error) {
	if source == nil || len(cfg.AllowedPeers) == 0 || len(cfg.Resources) == 0 ||
		cfg.MaxRequestBytes < 1 || cfg.MaxRequestBytes > 8192 ||
		cfg.MaxResponseBytes < 1 || cfg.MaxResponseBytes > 1<<20 || cfg.MaxConcurrent < 1 || cfg.MaxConcurrent > 4096 {
		return nil, ErrTransport
	}
	peers := make(map[[32]byte]bool, len(cfg.AllowedPeers))
	for _, p := range cfg.AllowedPeers {
		if p == ([32]byte{}) || peers[p] {
			return nil, ErrTransport
		}
		peers[p] = true
	}
	resources := make(map[topology.Resource]bool, len(cfg.Resources))
	for _, r := range cfg.Resources {
		if !validResource(r) || resources[r] {
			return nil, ErrTransport
		}
		resources[r] = true
	}
	slots := make(chan struct{}, cfg.MaxConcurrent)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil || len(r.TLS.VerifiedChains) == 0 || len(r.TLS.PeerCertificates) == 0 ||
			!peers[sha256.Sum256(r.TLS.PeerCertificates[0].Raw)] {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		default:
			http.Error(w, "placement unavailable", http.StatusServiceUnavailable)
			return
		}
		var req request
		if !decode(r.Body, cfg.MaxRequestBytes, &req) || !validResource(req.Resource) ||
			len(req.Challenge) != 32 || bytes.Equal(req.Challenge, make([]byte, 32)) {
			http.Error(w, "invalid request", http.StatusBadRequest)
			return
		}
		if !resources[req.Resource] {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		var challenge [32]byte
		copy(challenge[:], req.Challenge)
		signed, err := source.FetchPlacement(r.Context(), req.Resource, challenge)
		if err != nil || len(signed.Payload) == 0 || int64(len(signed.Payload)) > cfg.MaxResponseBytes ||
			len(signed.Signature) != ed25519.SignatureSize {
			http.Error(w, "placement unavailable", http.StatusServiceUnavailable)
			return
		}
		body, err := json.Marshal(response{signed.Payload, signed.Signature})
		if err != nil || int64(len(body)) > cfg.MaxResponseBytes {
			http.Error(w, "placement unavailable", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		_, _ = w.Write(body)
	}), nil
}

type ClientConfig struct {
	Endpoint, ServerName string
	Roots                *x509.CertPool
	Certificate          tls.Certificate
	Timeout              time.Duration
	MaxResponseBytes     int64
	MaxConnections       int
}

type Client struct {
	endpoint  string
	client    *http.Client
	transport *http.Transport
	maxBytes  int64
}

func NewClient(cfg ClientConfig) (*Client, error) {
	u, err := url.Parse(cfg.Endpoint)
	if err != nil || u.Scheme != "https" || u.Host == "" || u.User != nil || u.RawQuery != "" ||
		u.Fragment != "" || cfg.ServerName == "" || cfg.Roots == nil || len(cfg.Certificate.Certificate) == 0 ||
		cfg.Timeout <= 0 || cfg.MaxResponseBytes < 1 || cfg.MaxResponseBytes > 1<<20 ||
		cfg.MaxConnections < 1 || cfg.MaxConnections > 4096 {
		return nil, ErrTransport
	}
	tr := &http.Transport{
		Proxy: nil, DialContext: (&net.Dialer{Timeout: cfg.Timeout}).DialContext,
		TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: cfg.Roots.Clone(),
			ServerName: cfg.ServerName, Certificates: []tls.Certificate{cfg.Certificate}},
		TLSHandshakeTimeout: cfg.Timeout, ResponseHeaderTimeout: cfg.Timeout,
		MaxConnsPerHost: cfg.MaxConnections, MaxResponseHeaderBytes: cfg.MaxResponseBytes,
		DisableKeepAlives: true,
	}
	client := &http.Client{Transport: tr, Timeout: cfg.Timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return &Client{endpoint: u.String(), client: client, transport: tr, maxBytes: cfg.MaxResponseBytes}, nil
}

func (c *Client) Close() {
	if c != nil && c.transport != nil {
		c.transport.CloseIdleConnections()
	}
}

func (c *Client) FetchPlacement(ctx context.Context, resource topology.Resource, challenge [32]byte) (resilience.SignedPlacement, error) {
	if c == nil || c.client == nil || ctx == nil || !validResource(resource) || challenge == ([32]byte{}) {
		return resilience.SignedPlacement{}, ErrTransport
	}
	body, err := json.Marshal(request{resource, challenge[:]})
	if err != nil {
		return resilience.SignedPlacement{}, ErrTransport
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(body))
	if err != nil {
		return resilience.SignedPlacement{}, ErrTransport
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := c.client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return resilience.SignedPlacement{}, ctx.Err()
		}
		return resilience.SignedPlacement{}, ErrTransport
	}
	defer res.Body.Close()
	var out response
	if res.StatusCode != http.StatusOK || !decode(res.Body, c.maxBytes, &out) ||
		len(out.Payload) == 0 || len(out.Signature) != ed25519.SignatureSize {
		return resilience.SignedPlacement{}, ErrTransport
	}
	return resilience.SignedPlacement{Payload: out.Payload, Signature: out.Signature}, nil
}

var _ resilience.SignedPlacementSource = (*Client)(nil)
