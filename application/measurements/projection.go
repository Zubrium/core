package measurements

import (
	"time"

	"github.com/Zubrium/core/v3/application/balancing"
)

// Partition identifies a placement generation without exposing record keys.
type Partition struct {
	Module, Namespace, Shard string
	ID                       uint32
	Generation               uint64
}

// ActivityRates contains only the two measurements available at the routing
// boundary. Other metrics must be supplied by independently verified sources.
type ActivityRates struct {
	Shards     map[string]balancing.Vector
	Partitions map[Partition]balancing.Vector
}

// ProjectActivity converts completed routing calls into rates. A list without
// a known partition prevents partition attribution for its entire scope.
// It never assigns the cost of a shared call to an arbitrary partition.
func (r *AttemptRecorder) ProjectActivity(from, to time.Time) (ActivityRates, error) {
	values, err := r.Read(from, to)
	if err != nil {
		return ActivityRates{}, err
	}
	seconds := to.Sub(from).Seconds()
	if seconds <= 0 {
		return ActivityRates{}, ErrIncomplete
	}
	result := ActivityRates{Shards: make(map[string]balancing.Vector), Partitions: make(map[Partition]balancing.Vector)}
	for series, total := range values {
		if !series.PartitionKnown {
			return ActivityRates{}, ErrIncomplete
		}
		requests, latency := float64(total.Count)/seconds, total.Elapsed.Seconds()/seconds
		shard := result.Shards[series.Shard]
		shard[balancing.Requests] += requests
		shard[balancing.Latency] += latency
		result.Shards[series.Shard] = shard
		key := Partition{series.Module, series.Namespace, series.Shard, series.Partition, series.Generation}
		part := result.Partitions[key]
		part[balancing.Requests] += requests
		part[balancing.Latency] += latency
		result.Partitions[key] = part
	}
	return result, nil
}

// ActivityMetrics marks the only dimensions populated by ProjectActivity.
const ActivityMetrics balancing.MetricMask = 1<<balancing.Requests | 1<<balancing.Latency
