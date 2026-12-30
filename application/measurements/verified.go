package measurements

import (
	"context"
	"math"
	"time"

	"github.com/Zubrium/core/v3/application/balancing"
	"github.com/Zubrium/core/v3/domain/topology"
)

// Resource identifies the physical resource used by one metric.
type Resource struct {
	Metric balancing.Metric
	ID     string
}

// ResourceMap identifies the physical resource for each metric of a shard.
type ResourceMap [int(balancing.Queue) + 1]string

// MeasurementRule is an operator-approved method and maximum absolute error,
// expressed in the metric's canonical units. Demand must be a conservative
// transferable contribution, rather than a share inferred without validation.
type MeasurementRule struct {
	SampleMethod, DemandMethod     string
	MaxSampleError, MaxDemandError float64
	Capacity                       float64
}

type MeasurementPolicy struct {
	SourceID    string
	Window      time.Duration
	MaxEvidence int
	Resources   map[Resource]MeasurementRule
	Shards      map[string]ResourceMap
}

// Evidence describes one metric of one shard sample or partition demand.
// For a demand, To is the end of the latest sample of the owning shard.
type Evidence struct {
	Shard                  string
	Partition              uint32
	IsPartition            bool
	Metric                 balancing.Metric
	Resource, Unit, Method string
	From, To               time.Time
	AbsoluteError          float64
	Conservative           bool
}

type MeasuredSnapshot struct {
	SourceID, Module, Namespace string
	Snapshot                    balancing.Snapshot
	Evidence                    []Evidence
}

// MeasuredSource must be a trusted adapter. Evidence describes independently
// validated measurements; it cannot establish physical truth by itself.
type MeasuredSource interface {
	ReadMeasured(context.Context, string, string) (MeasuredSnapshot, error)
}

// VerifiedSource checks source identity, units, methods, resource identity,
// window and error limits before exposing a snapshot to the balancer.
type VerifiedSource struct {
	source MeasuredSource
	policy MeasurementPolicy
}

// MetricUnit returns the canonical unit for a balancing metric.
func MetricUnit(m balancing.Metric) string {
	switch m {
	case balancing.Requests:
		return "requests/s"
	case balancing.CPU:
		return "cpu-seconds/s"
	case balancing.Memory, balancing.DataBytes:
		return "bytes"
	case balancing.DiskIO:
		return "bytes/s"
	case balancing.Latency, balancing.LockWait:
		return "seconds/s"
	case balancing.Queue:
		return "operations"
	default:
		return ""
	}
}

func validError(v float64) bool { return !math.IsNaN(v) && !math.IsInf(v, 0) && v >= 0 }

func NewVerifiedSource(source MeasuredSource, policy MeasurementPolicy) (*VerifiedSource, error) {
	if source == nil || policy.SourceID == "" || policy.Window <= 0 || policy.MaxEvidence < 1 || len(policy.Resources) == 0 || len(policy.Shards) == 0 {
		return nil, ErrIncomplete
	}
	rules := make(map[Resource]MeasurementRule, len(policy.Resources))
	for resource, rule := range policy.Resources {
		if MetricUnit(resource.Metric) == "" || resource.ID == "" || rule.SampleMethod == "" || rule.DemandMethod == "" ||
			!validError(rule.MaxSampleError) || !validError(rule.MaxDemandError) ||
			!validError(rule.Capacity) || rule.Capacity == 0 {
			return nil, ErrIncomplete
		}
		rules[resource] = rule
	}
	policy.Resources = rules
	shards := make(map[string]ResourceMap, len(policy.Shards))
	for id, resources := range policy.Shards {
		if !topology.ValidShardID(id) {
			return nil, ErrIncomplete
		}
		for m, resource := range resources {
			if _, ok := rules[Resource{balancing.Metric(m), resource}]; !ok {
				return nil, ErrIncomplete
			}
		}
		shards[id] = resources
	}
	policy.Shards = shards
	return &VerifiedSource{source: source, policy: policy}, nil
}

// ReadMeasured returns the validated evidence together with a detached snapshot.
// It can be transported to another runtime for independent policy validation.
func (s *VerifiedSource) ReadMeasured(ctx context.Context, module, namespace string) (MeasuredSnapshot, error) {
	if s == nil || s.source == nil || ctx == nil || module == "" || namespace == "" {
		return MeasuredSnapshot{}, ErrIncomplete
	}
	if err := ctx.Err(); err != nil {
		return MeasuredSnapshot{}, err
	}
	measured, err := s.source.ReadMeasured(ctx, module, namespace)
	if err != nil {
		return MeasuredSnapshot{}, err
	}
	if err = ctx.Err(); err != nil {
		return MeasuredSnapshot{}, err
	}
	if measured.SourceID != s.policy.SourceID || measured.Module != module || measured.Namespace != namespace || len(measured.Evidence) > s.policy.MaxEvidence {
		return MeasuredSnapshot{}, ErrIncomplete
	}
	snapshot := measured.Snapshot
	const metrics = int(balancing.Queue) + 1
	if len(snapshot.Shards) == 0 || len(snapshot.Shards) != len(s.policy.Shards) || len(snapshot.Samples) < len(snapshot.Shards) ||
		len(snapshot.Samples) > s.policy.MaxEvidence/metrics ||
		len(snapshot.Partitions) > s.policy.MaxEvidence/metrics-len(snapshot.Samples) {
		return MeasuredSnapshot{}, ErrIncomplete
	}
	snapshot = balancing.Snapshot{
		Shards:     append([]balancing.Shard(nil), snapshot.Shards...),
		Samples:    append([]balancing.Sample(nil), snapshot.Samples...),
		Partitions: append([]balancing.Partition(nil), snapshot.Partitions...),
	}
	shards := make(map[string]balancing.Shard, len(snapshot.Shards))
	for _, shard := range snapshot.Shards {
		resources, configured := s.policy.Shards[shard.ID]
		if !topology.ValidShardID(shard.ID) || !configured {
			return MeasuredSnapshot{}, ErrIncomplete
		}
		if _, exists := shards[shard.ID]; exists {
			return MeasuredSnapshot{}, ErrIncomplete
		}
		for m, id := range shard.Resources {
			resource := Resource{balancing.Metric(m), id}
			rule, approved := s.policy.Resources[resource]
			capacity := shard.Capacity[m]
			if !approved || resources[m] != id || !validError(capacity) || capacity != rule.Capacity {
				return MeasuredSnapshot{}, ErrIncomplete
			}
		}
		shards[shard.ID] = shard
	}
	type key struct {
		shard  string
		part   uint32
		demand bool
		metric balancing.Metric
		end    int64
	}
	expected := make(map[key]Resource)
	latest := make(map[string]time.Time)
	latestUsage := make(map[string]balancing.Vector)
	windowShards := make(map[int64]int)
	add := func(k key, shard balancing.Shard) bool {
		if _, exists := expected[k]; exists || len(expected) >= s.policy.MaxEvidence {
			return false
		}
		expected[k] = Resource{k.metric, shard.Resources[k.metric]}
		return true
	}
	for _, sample := range snapshot.Samples {
		shard, ok := shards[sample.Shard]
		if !ok || sample.At.IsZero() || sample.Present != balancing.AllMetrics {
			return MeasuredSnapshot{}, ErrIncomplete
		}
		if sample.At.After(latest[sample.Shard]) {
			latest[sample.Shard] = sample.At
			latestUsage[sample.Shard] = sample.Usage
		}
		windowShards[sample.At.UnixNano()]++
		for m, v := range sample.Usage {
			if !validError(v) || !add(key{shard: sample.Shard, metric: balancing.Metric(m), end: sample.At.UnixNano()}, shard) {
				return MeasuredSnapshot{}, ErrIncomplete
			}
		}
	}
	for _, shard := range snapshot.Shards {
		if latest[shard.ID].IsZero() {
			return MeasuredSnapshot{}, ErrIncomplete
		}
	}
	// Each observation window must cover the entire inventory. Duplicate
	// shard/time pairs are rejected by add above.
	for _, count := range windowShards {
		if count != len(shards) {
			return MeasuredSnapshot{}, ErrIncomplete
		}
	}
	parts := make(map[uint32]bool)
	assigned := make(map[string]balancing.Vector)
	for _, part := range snapshot.Partitions {
		shard, ok := shards[part.Owner]
		if !ok || part.Namespace != namespace || part.Generation <= 0 || parts[part.ID] || part.Present != balancing.AllMetrics {
			return MeasuredSnapshot{}, ErrIncomplete
		}
		parts[part.ID] = true
		contribution := assigned[part.Owner]
		for m, v := range part.Demand {
			contribution[m] += v
			if !validError(v) || !validError(contribution[m]) || contribution[m] > latestUsage[part.Owner][m] ||
				!add(key{shard: part.Owner, part: part.ID, demand: true, metric: balancing.Metric(m), end: latest[part.Owner].UnixNano()}, shard) {
				return MeasuredSnapshot{}, ErrIncomplete
			}
		}
		assigned[part.Owner] = contribution
	}
	if len(expected) != len(measured.Evidence) {
		return MeasuredSnapshot{}, ErrIncomplete
	}
	for _, evidence := range measured.Evidence {
		k := key{evidence.Shard, evidence.Partition, evidence.IsPartition, evidence.Metric, evidence.To.UnixNano()}
		resource, ok := expected[k]
		if !ok || evidence.Resource != resource.ID || evidence.Unit != MetricUnit(resource.Metric) ||
			!evidence.From.Equal(evidence.To.Add(-s.policy.Window)) || !validError(evidence.AbsoluteError) {
			return MeasuredSnapshot{}, ErrIncomplete
		}
		rule := s.policy.Resources[resource]
		method, limit := rule.SampleMethod, rule.MaxSampleError
		if evidence.IsPartition {
			method, limit = rule.DemandMethod, rule.MaxDemandError
			if !evidence.Conservative {
				return MeasuredSnapshot{}, ErrIncomplete
			}
		}
		if evidence.Method != method || evidence.AbsoluteError > limit {
			return MeasuredSnapshot{}, ErrIncomplete
		}
		delete(expected, k)
	}
	measured.Snapshot = snapshot
	measured.Evidence = append([]Evidence(nil), measured.Evidence...)
	return measured, nil
}

func (s *VerifiedSource) Snapshot(ctx context.Context, module, namespace string) (balancing.Snapshot, error) {
	measured, err := s.ReadMeasured(ctx, module, namespace)
	if err != nil {
		return balancing.Snapshot{}, err
	}
	return measured.Snapshot, nil
}

var _ balancing.Measurements = (*VerifiedSource)(nil)
