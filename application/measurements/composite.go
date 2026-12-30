package measurements

import (
	"context"
	"time"

	"github.com/Zubrium/core/v3/application/balancing"
)

const (
	RoutedRequestsMethod = "routing-completed-attempts"
	RoutedLatencyMethod  = "routing-elapsed"
	routedMetrics        = 1<<balancing.Requests | 1<<balancing.Latency
	physicalMetrics      = balancing.AllMetrics &^ routedMetrics
)

// CompositeConfig joins authenticated routing observations with a trusted
// physical adapter. Physical must supply the other six metrics and their
// evidence; it must account for shared resources and all namespaces.
type CompositeConfig struct {
	Policy       MeasurementPolicy
	Participants []ParticipantSource
	Physical     MeasuredSource
}

type compositeSource struct {
	policy       MeasurementPolicy
	participants []ParticipantSource
	physical     MeasuredSource
}

// NewCompositeSource builds a verified source. It never substitutes routing
// statistics for physical measurements. Participants must cover every runtime
// that can route work to the measured shards.
func NewCompositeSource(cfg CompositeConfig) (*VerifiedSource, error) {
	if cfg.Physical == nil || len(cfg.Participants) == 0 {
		return nil, ErrIncomplete
	}
	seen := make(map[string]bool, len(cfg.Participants))
	for _, p := range cfg.Participants {
		if p.Source == nil || p.Participant.ID == "" || p.Participant.Incarnation == "" || seen[p.Participant.ID] {
			return nil, ErrIncomplete
		}
		seen[p.Participant.ID] = true
	}
	for _, resources := range cfg.Policy.Shards {
		for _, metric := range []balancing.Metric{balancing.Requests, balancing.Latency} {
			rule, ok := cfg.Policy.Resources[Resource{metric, resources[metric]}]
			method := RoutedRequestsMethod
			if metric == balancing.Latency {
				method = RoutedLatencyMethod
			}
			if !ok || rule.SampleMethod != method || rule.DemandMethod != method {
				return nil, ErrIncomplete
			}
		}
	}
	collector := &compositeSource{participants: append([]ParticipantSource(nil), cfg.Participants...), physical: cfg.Physical}
	verified, err := NewVerifiedSource(collector, cfg.Policy)
	if err != nil {
		return nil, err
	}
	collector.policy = verified.policy
	return verified, nil
}

func (c *compositeSource) ReadMeasured(ctx context.Context, module, namespace string) (MeasuredSnapshot, error) {
	if ctx == nil || module == "" || namespace == "" {
		return MeasuredSnapshot{}, ErrIncomplete
	}
	if err := ctx.Err(); err != nil {
		return MeasuredSnapshot{}, err
	}
	raw, err := c.physical.ReadMeasured(ctx, module, namespace)
	if err != nil {
		return MeasuredSnapshot{}, err
	}
	if raw.SourceID != c.policy.SourceID || raw.Module != module || raw.Namespace != namespace {
		return MeasuredSnapshot{}, ErrIncomplete
	}
	const metrics = int(balancing.Queue) + 1
	snapshot := raw.Snapshot
	if len(snapshot.Shards) != len(c.policy.Shards) || len(snapshot.Shards) == 0 ||
		len(snapshot.Samples) < len(snapshot.Shards) ||
		len(snapshot.Samples) > c.policy.MaxEvidence/metrics ||
		len(snapshot.Partitions) > c.policy.MaxEvidence/metrics-len(snapshot.Samples) ||
		len(raw.Evidence) > c.policy.MaxEvidence {
		return MeasuredSnapshot{}, ErrIncomplete
	}
	snapshot.Shards = append([]balancing.Shard(nil), snapshot.Shards...)
	snapshot.Samples = append([]balancing.Sample(nil), snapshot.Samples...)
	snapshot.Partitions = append([]balancing.Partition(nil), snapshot.Partitions...)
	evidence := append([]Evidence(nil), raw.Evidence...)
	shards := make(map[string]balancing.Shard, len(snapshot.Shards))
	for _, shard := range snapshot.Shards {
		if _, ok := c.policy.Shards[shard.ID]; !ok {
			return MeasuredSnapshot{}, ErrIncomplete
		}
		if _, duplicate := shards[shard.ID]; duplicate {
			return MeasuredSnapshot{}, ErrIncomplete
		}
		shards[shard.ID] = shard
	}
	parts := make(map[uint32]int, len(snapshot.Partitions))
	for i, part := range snapshot.Partitions {
		if _, duplicate := parts[part.ID]; duplicate || part.Namespace != namespace || part.Generation <= 0 ||
			part.Present != physicalMetrics || part.Demand[balancing.Requests] != 0 || part.Demand[balancing.Latency] != 0 {
			return MeasuredSnapshot{}, ErrIncomplete
		}
		if _, ok := shards[part.Owner]; !ok {
			return MeasuredSnapshot{}, ErrIncomplete
		}
		parts[part.ID] = i
	}
	type sampleKey struct {
		shard string
		at    int64
	}
	seen := make(map[sampleKey]bool, len(snapshot.Samples))
	times := make(map[int64]time.Time)
	var latest time.Time
	for _, sample := range snapshot.Samples {
		key := sampleKey{sample.Shard, sample.At.UnixNano()}
		if _, ok := shards[sample.Shard]; !ok || seen[key] || sample.At.IsZero() ||
			sample.Present != physicalMetrics || sample.Usage[balancing.Requests] != 0 || sample.Usage[balancing.Latency] != 0 {
			return MeasuredSnapshot{}, ErrIncomplete
		}
		seen[key] = true
		times[key.at] = sample.At
		if sample.At.After(latest) {
			latest = sample.At
		}
	}
	if len(times) > len(snapshot.Samples)/len(shards) || len(times)*len(shards) != len(snapshot.Samples) {
		return MeasuredSnapshot{}, ErrIncomplete
	}
	appendEvidence := func(shard string, part uint32, partition bool, metric balancing.Metric, at time.Time) {
		method := RoutedRequestsMethod
		if metric == balancing.Latency {
			method = RoutedLatencyMethod
		}
		evidence = append(evidence, Evidence{Shard: shard, Partition: part, IsPartition: partition,
			Metric: metric, Resource: c.policy.Shards[shard][metric], Unit: MetricUnit(metric),
			Method: method, From: at.Add(-c.policy.Window), To: at, Conservative: partition})
	}
	for _, at := range times {
		rates, err := CollectActivity(ctx, at.Add(-c.policy.Window), at, c.participants)
		if err != nil {
			return MeasuredSnapshot{}, err
		}
		for shard := range rates.Shards {
			if _, ok := shards[shard]; !ok {
				return MeasuredSnapshot{}, ErrIncomplete
			}
		}
		for p := range rates.Partitions {
			if p.Module != module || p.Namespace != namespace {
				continue
			}
			i, ok := parts[p.ID]
			if !ok || snapshot.Partitions[i].Owner != p.Shard || uint64(snapshot.Partitions[i].Generation) != p.Generation {
				return MeasuredSnapshot{}, ErrIncomplete
			}
			if at.Equal(latest) {
				for _, metric := range []balancing.Metric{balancing.Requests, balancing.Latency} {
					snapshot.Partitions[i].Demand[metric] = rates.Partitions[p][metric]
				}
			}
		}
		for i := range snapshot.Samples {
			sample := &snapshot.Samples[i]
			if !sample.At.Equal(at) {
				continue
			}
			for _, metric := range []balancing.Metric{balancing.Requests, balancing.Latency} {
				sample.Usage[metric] = rates.Shards[sample.Shard][metric]
				appendEvidence(sample.Shard, 0, false, metric, at)
			}
			sample.Present = balancing.AllMetrics
		}
	}
	for i := range snapshot.Partitions {
		part := &snapshot.Partitions[i]
		for _, metric := range []balancing.Metric{balancing.Requests, balancing.Latency} {
			appendEvidence(part.Owner, part.ID, true, metric, latest)
		}
		part.Present = balancing.AllMetrics
	}
	if err := ctx.Err(); err != nil {
		return MeasuredSnapshot{}, err
	}
	return MeasuredSnapshot{SourceID: raw.SourceID, Module: module, Namespace: namespace, Snapshot: snapshot, Evidence: evidence}, nil
}
