package measurements

import (
	"context"
	"math"
	"time"

	"github.com/Zubrium/core/v3/application/balancing"
)

// Participant identifies one runtime incarnation. A restarted runtime must
// receive a new incarnation from the trusted inventory.
type Participant struct{ ID, Incarnation string }

type ActivityReport struct {
	Participant Participant
	From, To    time.Time
	Rates       ActivityRates
}

// ActivitySource reads a completed window from a trusted runtime adapter.
// Implementations must honor cancellation and authenticate remote peers.
type ActivitySource interface {
	ReadActivity(context.Context, time.Time, time.Time) (ActivityReport, error)
}

type LocalSource struct {
	Participant Participant
	Recorder    *AttemptRecorder
}

func (s LocalSource) ReadActivity(ctx context.Context, from, to time.Time) (ActivityReport, error) {
	if ctx == nil || s.Recorder == nil {
		return ActivityReport{}, ErrIncomplete
	}
	if err := ctx.Err(); err != nil {
		return ActivityReport{}, err
	}
	report, err := s.Recorder.Report(s.Participant, from, to)
	if err != nil {
		return ActivityReport{}, err
	}
	if err = ctx.Err(); err != nil {
		return ActivityReport{}, err
	}
	return report, nil
}

// ParticipantSource binds an inventory entry to its trusted transport.
type ParticipantSource struct {
	Participant Participant
	Source      ActivitySource
}

// CollectActivity reads all participants without accepting partial results.
// Source calls are sequential so a slow adapter cannot create unbounded work.
func CollectActivity(ctx context.Context, from, to time.Time, sources []ParticipantSource) (ActivityRates, error) {
	if ctx == nil || len(sources) == 0 {
		return ActivityRates{}, ErrIncomplete
	}
	expected := make([]Participant, 0, len(sources))
	reports := make([]ActivityReport, 0, len(sources))
	for _, entry := range sources {
		if err := ctx.Err(); err != nil {
			return ActivityRates{}, err
		}
		if entry.Source == nil {
			return ActivityRates{}, ErrIncomplete
		}
		report, err := entry.Source.ReadActivity(ctx, from, to)
		if err != nil {
			return ActivityRates{}, err
		}
		if err = ctx.Err(); err != nil {
			return ActivityRates{}, err
		}
		if report.Participant != entry.Participant {
			return ActivityRates{}, ErrIncomplete
		}
		expected = append(expected, entry.Participant)
		reports = append(reports, report)
	}
	return MergeActivity(from, to, expected, reports)
}

// Report captures one continuous local observation window. The host supplies
// its identity from the trusted runtime inventory.
func (r *AttemptRecorder) Report(participant Participant, from, to time.Time) (ActivityReport, error) {
	if participant.ID == "" || participant.Incarnation == "" {
		return ActivityReport{}, ErrIncomplete
	}
	rates, err := r.ProjectActivity(from, to)
	if err != nil {
		return ActivityReport{}, err
	}
	return ActivityReport{Participant: participant, From: from, To: to, Rates: rates}, nil
}

// MergeActivity requires one report from every expected runtime for the same
// window. The caller must obtain the inventory and reports over a trusted
// channel. It does not establish physical resource identities or capacities.
func MergeActivity(from, to time.Time, expected []Participant, reports []ActivityReport) (ActivityRates, error) {
	if from.IsZero() || !to.After(from) || len(expected) == 0 || len(reports) != len(expected) {
		return ActivityRates{}, ErrIncomplete
	}
	pending := make(map[string]string, len(expected))
	for _, participant := range expected {
		if participant.ID == "" || participant.Incarnation == "" || pending[participant.ID] != "" {
			return ActivityRates{}, ErrIncomplete
		}
		pending[participant.ID] = participant.Incarnation
	}
	out := ActivityRates{Shards: make(map[string]balancing.Vector), Partitions: make(map[Partition]balancing.Vector)}
	type location struct {
		module, namespace string
		id                uint32
	}
	owners := make(map[location]Partition)
	generations := make(map[[2]string]uint64)
	for _, report := range reports {
		if pending[report.Participant.ID] != report.Participant.Incarnation || report.Participant.Incarnation == "" || !report.From.Equal(from) || !report.To.Equal(to) || report.Rates.Partitions == nil || report.Rates.Shards == nil {
			return ActivityRates{}, ErrIncomplete
		}
		delete(pending, report.Participant.ID)
		local := make(map[string]balancing.Vector)
		for p, v := range report.Rates.Partitions {
			if p.Module == "" || p.Namespace == "" || p.Shard == "" || p.Generation == 0 || !validActivity(v) {
				return ActivityRates{}, ErrIncomplete
			}
			ns := [2]string{p.Module, p.Namespace}
			if g, ok := generations[ns]; ok && g != p.Generation {
				return ActivityRates{}, ErrIncomplete
			}
			generations[ns] = p.Generation
			loc := location{p.Module, p.Namespace, p.ID}
			if owner, ok := owners[loc]; ok && owner != p {
				return ActivityRates{}, ErrIncomplete
			}
			owners[loc] = p
			local[p.Shard] = addActivity(local[p.Shard], v)
			out.Partitions[p] = addActivity(out.Partitions[p], v)
			out.Shards[p.Shard] = addActivity(out.Shards[p.Shard], v)
		}
		if len(local) != len(report.Rates.Shards) {
			return ActivityRates{}, ErrIncomplete
		}
		for shard, value := range local {
			other, ok := report.Rates.Shards[shard]
			if !ok || !validActivity(other) || !equalActivity(value, other) {
				return ActivityRates{}, ErrIncomplete
			}
		}
	}
	for _, v := range out.Shards {
		if !validActivity(v) {
			return ActivityRates{}, ErrIncomplete
		}
	}
	for _, v := range out.Partitions {
		if !validActivity(v) {
			return ActivityRates{}, ErrIncomplete
		}
	}
	return out, nil
}

func validActivity(v balancing.Vector) bool {
	for i, n := range v {
		if math.IsNaN(n) || math.IsInf(n, 0) || n < 0 || (ActivityMetrics&(1<<i) == 0 && n != 0) {
			return false
		}
	}
	return true
}

func addActivity(a, b balancing.Vector) balancing.Vector {
	for i := range a {
		a[i] += b[i]
	}
	return a
}

func equalActivity(a, b balancing.Vector) bool {
	for i := range a {
		if math.Abs(a[i]-b[i]) > 1e-9*math.Max(1, math.Max(a[i], b[i])) {
			return false
		}
	}
	return true
}
