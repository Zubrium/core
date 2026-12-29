package measurementhttp

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"net/http"

	"github.com/Zubrium/core/v3/application/measurements"
)

const measuredFormat = "core-measured-balancing-v1"

// MeasuredScope is an explicitly authorized module and namespace pair.
type MeasuredScope struct{ Module, Namespace string }

type MeasuredHandlerConfig struct {
	AllowedPeers [][32]byte
	Scopes       []MeasuredScope
	MaxBytes     int64
	Limits       SnapshotLimits
	MaxEvidence  int
	Concurrency  int
}

type measuredResponse struct {
	Format   string
	SourceID string
	Snapshot snapshotResponse
	Evidence []measurements.Evidence
}

// MeasuredHandler exposes validated measurements and their evidence. The
// listener must require verified client certificates and set explicit timeouts.
func MeasuredHandler(source *measurements.VerifiedSource, cfg MeasuredHandlerConfig) (http.Handler, error) {
	if source == nil || len(cfg.AllowedPeers) == 0 || len(cfg.Scopes) == 0 || cfg.MaxBytes < 1 ||
		cfg.MaxBytes > 16<<20 || !cfg.Limits.valid() || cfg.MaxEvidence < 1 ||
		cfg.Concurrency < 1 || cfg.Concurrency > 4096 {
		return nil, ErrTransport
	}
	peers := make(map[[32]byte]bool, len(cfg.AllowedPeers))
	for _, p := range cfg.AllowedPeers {
		if p == ([32]byte{}) || peers[p] {
			return nil, ErrTransport
		}
		peers[p] = true
	}
	scopes := make(map[snapshotRequest]bool, len(cfg.Scopes))
	for _, s := range cfg.Scopes {
		key := snapshotRequest{s.Module, s.Namespace}
		if !validScope(key) || scopes[key] {
			return nil, ErrTransport
		}
		scopes[key] = true
	}
	slots := make(chan struct{}, cfg.Concurrency)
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
			http.Error(w, "measurements unavailable", http.StatusServiceUnavailable)
			return
		}
		var scope snapshotRequest
		if decode(r.Body, 1024, &scope) != nil || !validScope(scope) {
			http.Error(w, "invalid scope", http.StatusBadRequest)
			return
		}
		if !scopes[scope] {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		value, err := source.ReadMeasured(r.Context(), scope.Module, scope.Namespace)
		if err != nil || len(value.Evidence) > cfg.MaxEvidence {
			http.Error(w, "measurements unavailable", http.StatusServiceUnavailable)
			return
		}
		snapshot := encodeSnapshot(scope, value.Snapshot)
		if _, err = snapshot.snapshot(scope, cfg.Limits); err != nil {
			http.Error(w, "measurements unavailable", http.StatusServiceUnavailable)
			return
		}
		body, err := json.Marshal(measuredResponse{measuredFormat, value.SourceID, snapshot, value.Evidence})
		if err != nil || int64(len(body)) > cfg.MaxBytes {
			http.Error(w, "measurements unavailable", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		_, _ = w.Write(body)
	}), nil
}

// MeasuredClient supplies evidence to a local VerifiedSource. It must not be
// passed directly to a balancer.
type MeasuredClient struct {
	client      *Client
	limits      SnapshotLimits
	maxEvidence int
}

func NewMeasuredClient(cfg ClientConfig, limits SnapshotLimits, maxEvidence int) (*MeasuredClient, error) {
	if !limits.valid() || maxEvidence < 1 {
		return nil, ErrTransport
	}
	c, err := newClient(cfg)
	if err != nil {
		return nil, err
	}
	return &MeasuredClient{client: c, limits: limits, maxEvidence: maxEvidence}, nil
}

func (c *MeasuredClient) Close() {
	if c != nil {
		c.client.Close()
	}
}

func (c *MeasuredClient) ReadMeasured(ctx context.Context, module, namespace string) (measurements.MeasuredSnapshot, error) {
	scope := snapshotRequest{module, namespace}
	if c == nil || c.client == nil || ctx == nil || !validScope(scope) {
		return measurements.MeasuredSnapshot{}, ErrTransport
	}
	body, err := json.Marshal(scope)
	if err != nil {
		return measurements.MeasuredSnapshot{}, ErrTransport
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.client.endpoint, bytes.NewReader(body))
	if err != nil {
		return measurements.MeasuredSnapshot{}, ErrTransport
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := c.client.client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return measurements.MeasuredSnapshot{}, ctx.Err()
		}
		return measurements.MeasuredSnapshot{}, ErrTransport
	}
	defer res.Body.Close()
	var out measuredResponse
	if res.StatusCode != http.StatusOK || decode(res.Body, c.client.maxBytes, &out) != nil ||
		out.Format != measuredFormat || out.SourceID == "" || len(out.Evidence) == 0 || len(out.Evidence) > c.maxEvidence {
		return measurements.MeasuredSnapshot{}, ErrTransport
	}
	snapshot, err := out.Snapshot.snapshot(scope, c.limits)
	if err != nil {
		return measurements.MeasuredSnapshot{}, ErrTransport
	}
	return measurements.MeasuredSnapshot{SourceID: out.SourceID, Module: module, Namespace: namespace,
		Snapshot: snapshot, Evidence: out.Evidence}, nil
}

var _ measurements.MeasuredSource = (*MeasuredClient)(nil)
