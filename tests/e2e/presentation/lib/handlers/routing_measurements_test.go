//go:build core_test_sources

package handlers

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/application/balancing"
	"github.com/Zubrium/core/v3/application/measurements"
	"github.com/Zubrium/core/v3/domain/access"
	"github.com/Zubrium/core/v3/domain/topology"
	"github.com/Zubrium/core/v3/presentation/lib/config"
)

// The physical fixture checks composition only. It is not a physical
// measurement or evidence of resource isolation.
type physicalRoutingFixture struct{ snapshot measurements.MeasuredSnapshot }

func (s physicalRoutingFixture) ReadMeasured(ctx context.Context, _, _ string) (measurements.MeasuredSnapshot, error) {
	return s.snapshot, ctx.Err()
}

func TestCompositeMeasurementsWithSQLiteRouting(t *testing.T) {
	root := t.TempDir()
	if err := os.Chmod(root, 0700); err != nil {
		t.Fatal(err)
	}
	objects := filepath.Join(root, "objects")
	if err := os.Mkdir(objects, 0700); err != nil {
		t.Fatal(err)
	}
	width := 100 * time.Millisecond
	recorder, err := measurements.NewAttemptRecorder(width, 100, 16)
	if err != nil {
		t.Fatal(err)
	}
	cfg := localStorageRuntimeConfig(filepath.Join(root, "system.db"), config.ObjectStoreConfig{Type: "fs", Directory: objects})
	groups := config.ShardingAccess{Monitoring: "shard_monitor", Shards: "shard_manage", Balancing: "shard_balance", Resources: "shard_resources", Coordinator: "shard_coordinator", Audit: "shard_audit"}
	for _, group := range []string{groups.Monitoring, groups.Shards, groups.Balancing, groups.Resources, groups.Coordinator, groups.Audit} {
		cfg.AccessGroups[group] = access.LevelWrite
	}
	p := topology.Placement{Strategy: topology.Single, Partitions: 1}
	cfg.Sharding = &config.ShardingConfig{SystemID: "system", Access: groups, OperationObserver: recorder, MaxJournalChangeBytes: 16 << 20,
		MigrationWorker: config.MigrationWorkerConfig{Concurrency: 1, PageRows: 1, PageBytes: 32 << 20, StepsPerTask: 1, LeaseDuration: 6 * time.Second, TaskTimeout: 3 * time.Second, PollInterval: 20 * time.Millisecond},
		Assignments:     []topology.Assignment{{ModuleID: "engine.test", Namespace: "records", Policy: p, InitialOwners: []string{"system"}, Initialize: true}}}
	r, _, err := startTestRuntime(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if err = recorder.Start(); err != nil {
		t.Fatal(err)
	}
	defer recorder.Stop()
	if err = r.Registry().Register("engine.test"); err != nil {
		t.Fatal(err)
	}
	store, err := r.registerDataModule(ModuleDataDescriptor{ModuleID: "engine.test", Namespaces: []ModuleDataNamespace{{Placement: Placement{Strategy: "single", Partitions: 1}, Mode: ModuleDataPersistent, Name: "records", ScopeTypes: []string{"global"}}}})
	if err != nil {
		t.Fatal(err)
	}
	from := time.Now().Truncate(width).Add(width)
	time.Sleep(time.Until(from))
	key := ModuleDataKey{Namespace: "records", ScopeType: "global", ScopeID: "global", RecordKey: "secret"}
	if _, err = store.Put(t.Context(), key, ModuleDataValue{Payload: []byte(`{"ok":true}`), PayloadVersion: 1}, ""); err != nil {
		t.Fatal(err)
	}
	if _, err = store.Get(t.Context(), key); err != nil {
		t.Fatal(err)
	}
	if _, err = store.Get(t.Context(), key); err != nil {
		t.Fatal(err)
	}
	to := time.Now().Truncate(width).Add(width)
	time.Sleep(time.Until(to))
	rates, err := recorder.ProjectActivity(from, to)
	if err != nil {
		t.Fatal(err)
	}
	var partition measurements.Partition
	for p := range rates.Partitions {
		partition = p
	}
	if partition.Module != "engine.test" || partition.Namespace != "records" || partition.Shard != "system" {
		t.Fatalf("unexpected placement: %+v", partition)
	}
	window := to.Sub(from)
	policy := measurements.MeasurementPolicy{SourceID: "fixture", Window: window, MaxEvidence: 16, Resources: map[measurements.Resource]measurements.MeasurementRule{}, Shards: map[string]measurements.ResourceMap{}}
	shard := balancing.Shard{ID: "system"}
	var resources measurements.ResourceMap
	sample := balancing.Sample{At: to, Shard: "system", Present: balancing.AllMetrics &^ (1<<balancing.Requests | 1<<balancing.Latency)}
	part := balancing.Partition{Namespace: "records", ID: partition.ID, Owner: "system", Generation: int64(partition.Generation), Present: sample.Present}
	raw := measurements.MeasuredSnapshot{SourceID: "fixture", Module: "engine.test", Namespace: "records"}
	for i := range shard.Capacity {
		metric := balancing.Metric(i)
		shard.Resources[i], resources[i], shard.Capacity[i] = "system", "system", 100
		method := "fixture"
		if metric == balancing.Requests {
			method = measurements.RoutedRequestsMethod
		}
		if metric == balancing.Latency {
			method = measurements.RoutedLatencyMethod
		}
		policy.Resources[measurements.Resource{Metric: metric, ID: "system"}] = measurements.MeasurementRule{SampleMethod: method, DemandMethod: method, Capacity: 100}
		if method != "fixture" {
			continue
		}
		e := measurements.Evidence{Shard: "system", Metric: metric, Resource: "system", Unit: measurements.MetricUnit(metric), Method: method, From: from, To: to}
		raw.Evidence = append(raw.Evidence, e)
		e.IsPartition, e.Partition, e.Conservative = true, partition.ID, true
		raw.Evidence = append(raw.Evidence, e)
	}
	policy.Shards["system"] = resources
	raw.Snapshot = balancing.Snapshot{Shards: []balancing.Shard{shard}, Samples: []balancing.Sample{sample}, Partitions: []balancing.Partition{part}}
	participant := measurements.Participant{ID: "local", Incarnation: "test"}
	source, err := measurements.NewCompositeSource(measurements.CompositeConfig{Policy: policy, Physical: physicalRoutingFixture{raw}, Participants: []measurements.ParticipantSource{{Participant: participant, Source: measurements.LocalSource{Participant: participant, Recorder: recorder}}}})
	if err != nil {
		t.Fatal(err)
	}
	got, err := source.Snapshot(t.Context(), "engine.test", "records")
	if err != nil {
		t.Fatal(err)
	}
	want := 3 / window.Seconds()
	if got.Samples[0].Usage[balancing.Requests] != want || got.Partitions[0].Demand[balancing.Requests] != want || got.Samples[0].Usage[balancing.Latency] <= 0 {
		t.Fatalf("routing measurements: %+v", got)
	}
}

func TestSQLiteRuntimeRecordsRoutingAttempts(t *testing.T) {
	root := t.TempDir()
	if err := os.Chmod(root, 0700); err != nil {
		t.Fatal(err)
	}
	objects := filepath.Join(root, "objects")
	if err := os.Mkdir(objects, 0700); err != nil {
		t.Fatal(err)
	}
	recorder, err := measurements.NewAttemptRecorder(100*time.Millisecond, 20, 10)
	if err != nil {
		t.Fatal(err)
	}
	cfg := localStorageRuntimeConfig(filepath.Join(root, "system.db"), config.ObjectStoreConfig{Type: "fs", Directory: objects})
	groups := config.ShardingAccess{Monitoring: "shard_monitor", Shards: "shard_manage", Balancing: "shard_balance", Resources: "shard_resources", Coordinator: "shard_coordinator", Audit: "shard_audit"}
	for _, group := range []string{groups.Monitoring, groups.Shards, groups.Balancing, groups.Resources, groups.Coordinator, groups.Audit} {
		cfg.AccessGroups[group] = access.LevelWrite
	}
	p := topology.Placement{Strategy: topology.Single, Partitions: 1}
	cfg.Sharding = &config.ShardingConfig{SystemID: "system", Access: groups, OperationObserver: recorder, MaxJournalChangeBytes: 16 << 20,
		MigrationWorker: config.MigrationWorkerConfig{Concurrency: 1, PageRows: 1, PageBytes: 32 << 20, StepsPerTask: 1, LeaseDuration: 6 * time.Second, TaskTimeout: 3 * time.Second, PollInterval: 20 * time.Millisecond},
		Assignments:     []topology.Assignment{{ModuleID: "engine.test", Namespace: "records", Policy: p, InitialOwners: []string{"system"}, Initialize: true}}}
	r, _, err := startTestRuntime(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if err = recorder.Start(); err != nil {
		t.Fatal(err)
	}
	defer recorder.Stop()
	if err = r.Registry().Register("engine.test"); err != nil {
		t.Fatal(err)
	}
	store, err := r.registerDataModule(ModuleDataDescriptor{ModuleID: "engine.test", Namespaces: []ModuleDataNamespace{{Placement: Placement{Strategy: "single", Partitions: 1}, Mode: ModuleDataPersistent, Name: "records", ScopeTypes: []string{"global"}}}})
	if err != nil {
		t.Fatal(err)
	}
	// Start on a full bucket, then wait for the last operation's bucket to close.
	width := 100 * time.Millisecond
	from := time.Now().Truncate(width).Add(width)
	time.Sleep(time.Until(from))
	key := ModuleDataKey{Namespace: "records", ScopeType: "global", ScopeID: "global", RecordKey: "secret"}
	if _, err = store.Put(t.Context(), key, ModuleDataValue{Payload: []byte(`{"ok":true}`), PayloadVersion: 1}, ""); err != nil {
		t.Fatal(err)
	}
	if _, err = store.Get(t.Context(), key); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err = store.List(t.Context(), "records", "global", "global", "", nil, 10); err != nil {
		t.Fatal(err)
	}
	to := time.Now().Truncate(width).Add(width)
	time.Sleep(time.Until(to))
	var known, unknown uint64
	for at := from; at.Before(to); at = at.Add(width) {
		values, readErr := recorder.Read(at, at.Add(width))
		if readErr != nil {
			continue
		}
		for series, total := range values {
			if series.Module != "engine.test" || series.Namespace != "records" || series.Shard != "system" || series.PartitionKnown && series.Partition != 0 {
				t.Fatalf("unexpected series %+v", series)
			}
			if series.PartitionKnown {
				known += total.Count
			} else {
				unknown += total.Count
			}
		}
	}
	if known != 3 || unknown != 0 {
		t.Fatalf("known=%d unknown=%d", known, unknown)
	}
}
