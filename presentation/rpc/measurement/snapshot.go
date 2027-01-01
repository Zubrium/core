package measurementhttp

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"math"
	"net/http"
	"time"

	"github.com/Zubrium/core/v3/application/balancing"
	"github.com/Zubrium/core/v3/domain/topology"
)

const snapshotFormat = "core-balancing-v1"
const metricCount = int(balancing.Queue) + 1

// SnapshotLimits bound both the received document and its collections.
// Transport byte limits are configured separately through ClientConfig.
type SnapshotLimits struct {
	Shards, Samples, Partitions int
}

func (l SnapshotLimits) valid() bool {
	return l.Shards > 0 && l.Samples > 0 && l.Partitions > 0 && l.Partitions <= int(topology.MaxPartitions)
}

type snapshotRequest struct {
	Module    string `json:"module"`
	Namespace string `json:"namespace"`
}

type wireShard struct {
	ID        string    `json:"id"`
	Resources []string  `json:"resources"`
	Capacity  []float64 `json:"capacity"`
}

type wireSample struct {
	At      time.Time            `json:"at"`
	Shard   string               `json:"shard"`
	Usage   []float64            `json:"usage"`
	Present balancing.MetricMask `json:"present"`
}

type wirePartition struct {
	Namespace  string               `json:"namespace"`
	ID         uint32               `json:"id"`
	Owner      string               `json:"owner"`
	Generation int64                `json:"generation"`
	Demand     []float64            `json:"demand"`
	Present    balancing.MetricMask `json:"present"`
	LastMoved  time.Time            `json:"last_moved"`
}

type snapshotResponse struct {
	Format     string          `json:"format"`
	Scope      snapshotRequest `json:"scope"`
	Shards     []wireShard     `json:"shards"`
	Samples    []wireSample    `json:"samples"`
	Partitions []wirePartition `json:"partitions"`
}

func validScope(s snapshotRequest) bool {
	return s.Module != "" && s.Namespace != "" && len(s.Module) <= 256 && len(s.Namespace) <= 256
}

func vector(values []float64, positive bool) (balancing.Vector, bool) {
	var v balancing.Vector
	if len(values) != metricCount {
		return v, false
	}
	for i, n := range values {
		if math.IsNaN(n) || math.IsInf(n, 0) || n < 0 || positive && n == 0 {
			return v, false
		}
		v[i] = n
	}
	return v, true
}

func (r snapshotResponse) snapshot(scope snapshotRequest, limits SnapshotLimits) (balancing.Snapshot, error) {
	if !limits.valid() || !validScope(scope) || r.Format != snapshotFormat || r.Scope != scope ||
		len(r.Shards) == 0 || len(r.Shards) > limits.Shards || len(r.Samples) > limits.Samples || len(r.Partitions) > limits.Partitions {
		return balancing.Snapshot{}, ErrTransport
	}
	out := balancing.Snapshot{}
	ids := make(map[string]bool, len(r.Shards))
	for _, s := range r.Shards {
		capacity, ok := vector(s.Capacity, true)
		if !ok || !topology.ValidShardID(s.ID) || ids[s.ID] || len(s.Resources) != metricCount {
			return balancing.Snapshot{}, ErrTransport
		}
		shard := balancing.Shard{ID: s.ID, Capacity: capacity}
		for i, resource := range s.Resources {
			if resource == "" || len(resource) > 256 {
				return balancing.Snapshot{}, ErrTransport
			}
			shard.Resources[i] = resource
		}
		ids[s.ID] = true
		out.Shards = append(out.Shards, shard)
	}
	for _, s := range r.Samples {
		usage, ok := vector(s.Usage, false)
		if !ok || !ids[s.Shard] || s.At.IsZero() || s.Present != balancing.AllMetrics {
			return balancing.Snapshot{}, ErrTransport
		}
		out.Samples = append(out.Samples, balancing.Sample{At: s.At, Shard: s.Shard, Usage: usage, Present: s.Present})
	}
	parts := make(map[uint32]bool, len(r.Partitions))
	for _, p := range r.Partitions {
		demand, ok := vector(p.Demand, false)
		if !ok || p.Namespace != scope.Namespace || !ids[p.Owner] || p.Generation <= 0 ||
			p.ID >= topology.MaxPartitions || parts[p.ID] || p.Present != balancing.AllMetrics {
			return balancing.Snapshot{}, ErrTransport
		}
		parts[p.ID] = true
		out.Partitions = append(out.Partitions, balancing.Partition{Namespace: p.Namespace, ID: p.ID, Owner: p.Owner,
			Generation: p.Generation, Demand: demand, Present: p.Present, LastMoved: p.LastMoved})
	}
	return out, nil
}

func encodeSnapshot(scope snapshotRequest, s balancing.Snapshot) snapshotResponse {
	r := snapshotResponse{Format: snapshotFormat, Scope: scope}
	for _, shard := range s.Shards {
		r.Shards = append(r.Shards, wireShard{shard.ID, shard.Resources[:], shard.Capacity[:]})
	}
	for _, sample := range s.Samples {
		r.Samples = append(r.Samples, wireSample{sample.At, sample.Shard, sample.Usage[:], sample.Present})
	}
	for _, part := range s.Partitions {
		r.Partitions = append(r.Partitions, wirePartition{part.Namespace, part.ID, part.Owner, part.Generation, part.Demand[:], part.Present, part.LastMoved})
	}
	return r
}

// SnapshotHandler serves a trusted physical measurement source over a separate
// mutually authenticated TLS listener. It never creates or exposes a listener.
func SnapshotHandler(source balancing.Measurements, allowed [][32]byte, maxBytes int64, limits SnapshotLimits, concurrency int) (http.Handler, error) {
	if source == nil || len(allowed) == 0 || maxBytes < 1 || maxBytes > 16<<20 || !limits.valid() || concurrency < 1 {
		return nil, ErrTransport
	}
	peers := make(map[[32]byte]bool, len(allowed))
	for _, peer := range allowed {
		peers[peer] = true
	}
	slots := make(chan struct{}, concurrency)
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
		s, err := source.Snapshot(r.Context(), scope.Module, scope.Namespace)
		if err != nil || len(s.Shards) > limits.Shards || len(s.Samples) > limits.Samples || len(s.Partitions) > limits.Partitions {
			http.Error(w, "measurements unavailable", http.StatusServiceUnavailable)
			return
		}
		out := encodeSnapshot(scope, s)
		if _, err = out.snapshot(scope, limits); err != nil {
			http.Error(w, "measurements unavailable", http.StatusServiceUnavailable)
			return
		}
		body, err := json.Marshal(out)
		if err != nil || int64(len(body)) > maxBytes {
			http.Error(w, "measurements unavailable", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		_, _ = w.Write(body)
	}), nil
}

// SnapshotClient is a trusted remote balancing.Measurements adapter. Its
// endpoint must be bound to the operator's physical measurement service.
type SnapshotClient struct {
	client *Client
	limits SnapshotLimits
}

func NewSnapshotClient(cfg ClientConfig, limits SnapshotLimits) (*SnapshotClient, error) {
	if !limits.valid() {
		return nil, ErrTransport
	}
	client, err := newClient(cfg)
	if err != nil {
		return nil, err
	}
	return &SnapshotClient{client: client, limits: limits}, nil
}

func (c *SnapshotClient) Close() {
	if c != nil {
		c.client.Close()
	}
}

func (c *SnapshotClient) Snapshot(ctx context.Context, module, namespace string) (balancing.Snapshot, error) {
	scope := snapshotRequest{module, namespace}
	if c == nil || c.client == nil || ctx == nil || !validScope(scope) {
		return balancing.Snapshot{}, ErrTransport
	}
	body, err := json.Marshal(scope)
	if err != nil {
		return balancing.Snapshot{}, ErrTransport
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.client.endpoint, bytes.NewReader(body))
	if err != nil {
		return balancing.Snapshot{}, ErrTransport
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := c.client.client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return balancing.Snapshot{}, ctx.Err()
		}
		return balancing.Snapshot{}, ErrTransport
	}
	defer res.Body.Close()
	var out snapshotResponse
	if res.StatusCode != http.StatusOK || decode(res.Body, c.client.maxBytes, &out) != nil {
		return balancing.Snapshot{}, ErrTransport
	}
	return out.snapshot(scope, c.limits)
}

var _ balancing.Measurements = (*SnapshotClient)(nil)
