//go:build core_test_sources

package measurements

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/application/balancing"
	"github.com/Zubrium/core/v3/application/routing"
)

func compositeFixture(t *testing.T) (CompositeConfig, *MeasuredSnapshot, *AttemptRecorder, *time.Time) {
	t.Helper()
	now := time.Unix(90, 0).UTC()
	recorder, err := NewAttemptRecorder(time.Second, 64, 16)
	if err != nil {
		t.Fatal(err)
	}
	recorder.now = func() time.Time { return now }
	if err := recorder.Start(); err != nil {
		t.Fatal(err)
	}
	now = time.Unix(95, 0).UTC()
	recorder.ObserveAttempt(routing.Attempt{Module: "engine", Namespace: "records", Shard: "a", Partition: 1, PartitionKnown: true, Generation: 2, Elapsed: 2 * time.Second})
	recorder.ObserveAttempt(routing.Attempt{Module: "other", Namespace: "other", Shard: "b", Partition: 3, PartitionKnown: true, Generation: 1, Elapsed: 3 * time.Second})
	now = time.Unix(105, 0).UTC()
	recorder.ObserveAttempt(routing.Attempt{Module: "engine", Namespace: "records", Shard: "a", Partition: 1, PartitionKnown: true, Generation: 2, Elapsed: 4 * time.Second})
	now = time.Unix(120, 0).UTC()
	policy := MeasurementPolicy{SourceID: "physical", Window: 10 * time.Second, MaxEvidence: 64,
		Resources: map[Resource]MeasurementRule{}, Shards: map[string]ResourceMap{}}
	raw := &MeasuredSnapshot{SourceID: "physical", Module: "engine", Namespace: "records"}
	for _, id := range []string{"a", "b"} {
		shard := balancing.Shard{ID: id}
		var resources ResourceMap
		for i := range shard.Capacity {
			metric := balancing.Metric(i)
			shard.Resources[i], resources[i], shard.Capacity[i] = id, id, 100
			method := "physical"
			if metric == balancing.Requests {
				method = RoutedRequestsMethod
			} else if metric == balancing.Latency {
				method = RoutedLatencyMethod
			}
			policy.Resources[Resource{metric, id}] = MeasurementRule{SampleMethod: method, DemandMethod: method, Capacity: 100}
		}
		policy.Shards[id] = resources
		raw.Snapshot.Shards = append(raw.Snapshot.Shards, shard)
		for _, sec := range []int64{100, 110} {
			at := time.Unix(sec, 0).UTC()
			sample := balancing.Sample{At: at, Shard: id, Present: physicalMetrics}
			for i := range sample.Usage {
				metric := balancing.Metric(i)
				if physicalMetrics&(1<<metric) == 0 {
					continue
				}
				sample.Usage[i] = 1
				raw.Evidence = append(raw.Evidence, Evidence{Shard: id, Metric: metric, Resource: id,
					Unit: MetricUnit(metric), Method: "physical", From: at.Add(-policy.Window), To: at})
			}
			raw.Snapshot.Samples = append(raw.Snapshot.Samples, sample)
		}
	}
	part := balancing.Partition{Namespace: "records", ID: 1, Owner: "a", Generation: 2, Present: physicalMetrics}
	at := time.Unix(110, 0).UTC()
	for i := range part.Demand {
		metric := balancing.Metric(i)
		if physicalMetrics&(1<<metric) == 0 {
			continue
		}
		part.Demand[i] = 1
		raw.Evidence = append(raw.Evidence, Evidence{Shard: "a", Partition: 1, IsPartition: true,
			Metric: metric, Resource: "a", Unit: MetricUnit(metric), Method: "physical",
			From: at.Add(-policy.Window), To: at, Conservative: true})
	}
	raw.Snapshot.Partitions = []balancing.Partition{part}
	participant := Participant{ID: "runtime", Incarnation: "one"}
	return CompositeConfig{Policy: policy, Physical: measuredStub{*raw},
		Participants: []ParticipantSource{{Participant: participant, Source: LocalSource{participant, recorder}}}}, raw, recorder, &now
}

func TestCompositeSourceUsesRealRoutingAndPhysicalEvidence(t *testing.T) {
	cfg, raw, _, _ := compositeFixture(t)
	source, err := NewCompositeSource(cfg)
	if err != nil {
		t.Fatal(err)
	}
	got, err := source.Snapshot(t.Context(), "engine", "records")
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Samples) != 4 || len(got.Partitions) != 1 {
		t.Fatalf("unexpected snapshot: %+v", got)
	}
	for _, sample := range got.Samples {
		want := .1
		if sample.Shard == "b" && sample.At.Unix() == 110 {
			want = 0
		}
		if sample.Present != balancing.AllMetrics || sample.Usage[balancing.Requests] != want {
			t.Fatalf("missing routed activity: %+v", sample)
		}
		if sample.Shard == "b" && sample.At.Unix() == 100 && sample.Usage[balancing.Latency] != .3 {
			t.Fatalf("other namespace omitted: %+v", sample)
		}
	}
	if p := got.Partitions[0]; p.Demand[balancing.Requests] != .1 || p.Demand[balancing.Latency] != .4 {
		t.Fatalf("partition demand: %+v", p)
	}
	if raw.Snapshot.Samples[0].Present != physicalMetrics || raw.Snapshot.Partitions[0].Present != physicalMetrics {
		t.Fatal("collector changed physical source buffers")
	}
}

func TestCompositeSourceRejectsIncompleteInputs(t *testing.T) {
	for name, mutate := range map[string]func(*CompositeConfig, *MeasuredSnapshot, *AttemptRecorder, *time.Time){
		"missing physical": func(c *CompositeConfig, _ *MeasuredSnapshot, _ *AttemptRecorder, _ *time.Time) { c.Physical = nil },
		"duplicate runtime": func(c *CompositeConfig, _ *MeasuredSnapshot, _ *AttemptRecorder, _ *time.Time) {
			c.Participants = append(c.Participants, c.Participants[0])
		},
		"missing metric evidence": func(_ *CompositeConfig, r *MeasuredSnapshot, _ *AttemptRecorder, _ *time.Time) {
			r.Evidence = r.Evidence[1:]
		},
		"partial shard": func(_ *CompositeConfig, r *MeasuredSnapshot, _ *AttemptRecorder, _ *time.Time) {
			r.Snapshot.Samples = r.Snapshot.Samples[1:]
		},
		"wrong generation": func(_ *CompositeConfig, r *MeasuredSnapshot, _ *AttemptRecorder, _ *time.Time) {
			r.Snapshot.Partitions[0].Generation++
		},
		"unknown routing": func(_ *CompositeConfig, _ *MeasuredSnapshot, r *AttemptRecorder, now *time.Time) {
			*now = time.Unix(108, 0).UTC()
			r.ObserveAttempt(routing.Attempt{Module: "engine", Namespace: "records", Shard: "a", Generation: 2})
			*now = time.Unix(120, 0).UTC()
		},
	} {
		t.Run(name, func(t *testing.T) {
			cfg, raw, recorder, now := compositeFixture(t)
			mutate(&cfg, raw, recorder, now)
			cfg.Physical = func() MeasuredSource {
				if name == "missing physical" {
					return nil
				}
				return measuredStub{*raw}
			}()
			source, err := NewCompositeSource(cfg)
			if err == nil {
				_, err = source.Snapshot(t.Context(), "engine", "records")
			}
			if !errors.Is(err, ErrIncomplete) {
				t.Fatalf("accepted invalid input: %v", err)
			}
		})
	}
	cfg, _, _, _ := compositeFixture(t)
	source, err := NewCompositeSource(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := source.Snapshot(ctx, "engine", "records"); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation: %v", err)
	}
}
