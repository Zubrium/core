//go:build core_test_sources

package repositories

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	app "github.com/Zubrium/core/v3/application/data"
	"github.com/Zubrium/core/v3/application/routing"
	d "github.com/Zubrium/core/v3/domain/data"
	"github.com/Zubrium/core/v3/domain/topology"
	sqlite "github.com/Zubrium/core/v3/infrastructure/db/adapters/sqlite"
)

// Return an unknown outcome after the physical write has committed.
type quotaFaultRepository struct {
	d.Repository
	mu        sync.Mutex
	key       string
	remaining int
}

func (r *quotaFaultRepository) Put(ctx context.Context, module string, key d.Key, value d.Value, rev d.Revision, payload, index int) (d.Record, error) {
	row, err := r.Repository.Put(ctx, module, key, value, rev, payload, index)
	if err != nil {
		return row, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if key.RecordKey == r.key {
		r.remaining--
		if r.remaining == 0 {
			return d.Record{}, d.ErrOutcomeUnknown
		}
	}
	return row, nil
}

func quotaFixture(t *testing.T) (*routing.Snapshot, app.ModuleDataDescriptor, app.ModuleDataLimits) {
	t.Helper()
	root := t.TempDir()
	if err := os.Chmod(root, 0700); err != nil {
		t.Fatal(err)
	}
	repos := map[string]d.Repository{}
	for _, name := range []string{"left", "right"} {
		path := filepath.Join(root, name+".db")
		t.Logf("disposable SQLite %s", path)
		db, err := sqlite.OpenSQLite(t.Context(), sqlite.SQLiteConfig{Path: path, MaxConnections: 4, BusyTimeout: 2 * time.Second})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := db.Close(); err != nil {
				t.Error(err)
			}
		})
		repos[name] = ModuleDataRepository{Pool: db.RelationalPool()}
	}
	return quotaFixtureWithRepositories(t, repos)
}

func quotaFixtureWithRepositories(t *testing.T, repos map[string]d.Repository) (*routing.Snapshot, app.ModuleDataDescriptor, app.ModuleDataLimits) {
	t.Helper()
	sum := sha256.Sum256([]byte(t.Name()))
	module := fmt.Sprintf("engine.quota-%x", sum[:8])
	policy := topology.Placement{Strategy: topology.Affinity, Partitions: 2}
	snap, err := routing.NewSnapshot(module, "records", 1, policy, []string{"left", "right"}, repos)
	if err != nil {
		t.Fatal(err)
	}
	cfg := &app.EventConfig{Subscribers: []string{"delivery"}, Retention: time.Millisecond,
		InitialPartitionBytes: 600, MaxPartitionBytes: 1800, MaxTotalBytes: 2400, QuotaTransferBytes: 600,
		QuotaReclaimDelay: time.Millisecond, MaxPendingPerSubscriber: 200, MaxPendingPerSubscriberPartition: 100, MaxAttempts: 2, MaxRecoveryRounds: 1, RetryDelay: time.Millisecond}
	desc := app.ModuleDataDescriptor{ModuleID: module, Namespaces: []app.ModuleDataNamespace{{Name: "records", Mode: app.StoragePersistent, Placement: policy, ScopeTypes: []string{"global"}, Commit: &app.CommitConfig{Operations: map[string]time.Duration{"create": time.Hour}, Events: cfg}}}}
	limits := app.ModuleDataLimits{MaxEphemeralRecords: 1024, MaxEphemeralBytes: 64 << 20, MaxPayloadBytes: 4096, MaxIndexBytes: 1024, MaxBatchBytes: 65536, MaxPageBytes: 1 << 20, MaxSelectors: 4, MaxSelectorValues: 8, MaxPageSize: 20, MaxBatchOperations: 20}
	return snap, desc, limits
}

func quotaStore(t *testing.T, repo d.Repository, desc app.ModuleDataDescriptor, limits app.ModuleDataLimits) *app.Store {
	t.Helper()
	s, err := app.NewStore(repo, repo, desc, limits)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func quotaRequest(t *testing.T, s *app.Store, part uint32, id string) app.CommitRequest {
	t.Helper()
	var ordering, scope string
	for i := 0; ordering == "" || scope == ""; i++ {
		if i > 10000 {
			t.Fatal("partition not found")
		}
		candidate := fmt.Sprintf("key-%d", i)
		p, err := s.EventPartition("records", candidate)
		if err != nil {
			t.Fatal(err)
		}
		if p == part && ordering == "" {
			ordering = candidate
		}
		k := d.Key{Namespace: "records", ScopeType: "global", ScopeID: candidate, RecordKey: id}
		p, err = topology.PartitionFor(topology.Placement{Strategy: topology.Affinity, Partitions: 2}, k)
		if err != nil {
			t.Fatal(err)
		}
		if p == part && scope == "" {
			scope = candidate
		}
	}
	v := d.Value{Payload: []byte(`{"n":1}`), PayloadVersion: 1}
	payload, _ := json.Marshal(map[string]string{"value": strings.Repeat("x", 300)})
	return app.CommitRequest{Token: app.CommitToken{OperationID: "create", Key: id, IssuedAt: time.Now()},
		Mutations: []d.Mutation{{Key: d.Key{Namespace: "records", ScopeType: "global", ScopeID: scope, RecordKey: id}, Value: &v}},
		Events:    []app.EventRequest{{OrderingKey: ordering, Payload: payload}}, Result: []byte(`{"ok":true}`)}
}

func TestSQLiteEventQuotaLostAcknowledgements(t *testing.T) {
	testEventQuotaLostAcknowledgements(t, quotaFixture)
}

func testEventQuotaLostAcknowledgements(t *testing.T, fixture func(*testing.T) (*routing.Snapshot, app.ModuleDataDescriptor, app.ModuleDataLimits)) {
	t.Helper()
	for _, tc := range []struct {
		name, key  string
		occurrence int
	}{
		{"reserve", "event:quota:reserve", 1}, {"local", "event:usage", 1}, {"finalize", "event:quota:reserve", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snap, desc, limits := fixture(t)
			store := quotaStore(t, snap, desc, limits)
			first := quotaRequest(t, store, 1, "first")
			if _, err := store.Commit(t.Context(), first); err != nil {
				t.Fatal(err)
			}
			second := quotaRequest(t, store, 1, "second")
			fault := &quotaFaultRepository{Repository: snap, key: tc.key, remaining: tc.occurrence}
			failing := quotaStore(t, fault, desc, limits)
			if _, err := failing.Commit(t.Context(), second); !errors.Is(err, d.ErrOutcomeUnknown) {
				t.Fatalf("expected unknown outcome, got %v", err)
			}
			store = quotaStore(t, snap, desc, limits)
			if err := store.ReclaimEventQuota(t.Context(), "records", 1); err != nil {
				t.Fatal(err)
			}
			if _, err := store.Commit(t.Context(), second); err != nil {
				t.Fatal(err)
			}
			replay, err := store.Commit(t.Context(), second)
			if err != nil || !replay.Replayed {
				t.Fatalf("replay=%+v err=%v", replay, err)
			}
			row, err := snap.Get(t.Context(), desc.ModuleID, d.Key{Namespace: "records", ScopeType: topology.InternalScope, ScopeID: "0", RecordKey: "event:quota:reserve"})
			if err != nil {
				t.Fatal(err)
			}
			var reserve struct {
				Bytes   int64
				Pending any
			}
			if json.Unmarshal(row.Payload, &reserve) != nil || reserve.Pending != nil || reserve.Bytes != 600 {
				t.Fatalf("reserve %s", row.Payload)
			}
		})
	}
}

func TestSQLiteEventQuotaConcurrentAndReclaim(t *testing.T) {
	snap, desc, limits := quotaFixture(t)
	store := quotaStore(t, snap, desc, limits)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	errs := make(chan error, 40)
	var successes sync.Map
	for i := 0; i < 40; i++ {
		req := quotaRequest(t, store, uint32(i%2), fmt.Sprintf("record-%d", i))
		wg.Add(1)
		go func() {
			defer wg.Done()
			for attempt := 0; attempt < 32; attempt++ {
				_, err := store.Commit(ctx, req)
				if errors.Is(err, d.ErrConflict) {
					continue
				}
				if err == nil {
					successes.Store(req.Events[0].OrderingKey, true)
				} else if !errors.Is(err, d.ErrLimit) {
					errs <- err
				}
				return
			}
			errs <- errors.New("retry limit")
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	successesCount := 0
	successes.Range(func(_, _ any) bool { successesCount++; return true })
	if successesCount != 2 {
		t.Fatalf("expected both partitions active, got %d", successesCount)
	}
	var allocated, used int64
	for part := 0; part < 2; part++ {
		row, err := snap.Get(ctx, desc.ModuleID, d.Key{Namespace: "records", ScopeType: topology.InternalScope, ScopeID: fmt.Sprint(part), RecordKey: "event:usage"})
		if err != nil {
			t.Fatal(err)
		}
		var usage struct{ Limit, Bytes int64 }
		if err = json.Unmarshal(row.Payload, &usage); err != nil || usage.Bytes > usage.Limit {
			t.Fatalf("usage %s %v", row.Payload, err)
		}
		allocated += usage.Limit
		used += usage.Bytes
	}
	row, err := snap.Get(ctx, desc.ModuleID, d.Key{Namespace: "records", ScopeType: topology.InternalScope, ScopeID: "0", RecordKey: "event:quota:reserve"})
	if err != nil {
		t.Fatal(err)
	}
	var reserve struct {
		Bytes   int64
		Pending any
	}
	if json.Unmarshal(row.Payload, &reserve) != nil || reserve.Pending != nil || allocated+reserve.Bytes != 2400 || used > allocated {
		t.Fatalf("allocated=%d used=%d reserve=%s", allocated, used, row.Payload)
	}
	for part := uint32(0); part < 2; part++ {
		req := quotaRequest(t, store, part, "unused")
		for {
			event, err := store.NextEvent(ctx, "records", req.Events[0].OrderingKey, "delivery")
			if errors.Is(err, d.ErrNotFound) {
				break
			}
			if err != nil {
				t.Fatal(err)
			}
			if err = store.AckEvent(ctx, "records", event.OrderingKey, "delivery", event.Sequence, event.ID); err != nil {
				t.Fatal(err)
			}
		}
	}
	time.Sleep(2 * time.Millisecond)
	for part := uint32(0); part < 2; part++ {
		req := quotaRequest(t, store, part, "unused")
		for {
			n, err := store.PruneEvents(ctx, "records", req.Events[0].OrderingKey, 20)
			if err != nil {
				t.Fatal(err)
			}
			if n == 0 {
				break
			}
		}
		if err := store.ReclaimEventQuota(ctx, "records", part); err != nil {
			t.Fatal(err)
		}
	}
	row, err = snap.Get(ctx, desc.ModuleID, d.Key{Namespace: "records", ScopeType: topology.InternalScope, ScopeID: "0", RecordKey: "event:quota:reserve"})
	if err != nil || json.Unmarshal(row.Payload, &reserve) != nil || reserve.Bytes != 1200 {
		t.Fatalf("reserve after reclaim %s %v", row.Payload, err)
	}
}

type quotaUnavailableRepository struct{ d.Repository }

func (r quotaUnavailableRepository) Get(ctx context.Context, module string, key d.Key) (d.Record, error) {
	if key.RecordKey == "event:quota:reserve" {
		return d.Record{}, errors.New("catalog unavailable")
	}
	return r.Repository.Get(ctx, module, key)
}

func TestSQLiteEventQuotaCatalogOutage(t *testing.T) {
	snap, desc, limits := quotaFixture(t)
	store := quotaStore(t, quotaUnavailableRepository{snap}, desc, limits)
	first := quotaRequest(t, store, 1, "first")
	if _, err := store.Commit(t.Context(), first); err != nil {
		t.Fatalf("local allocation unavailable: %v", err)
	}
	second := quotaRequest(t, store, 1, "second")
	if _, err := store.Commit(t.Context(), second); !errors.Is(err, app.ErrModuleDataUnavailable) {
		t.Fatalf("expected unavailable reserve, got %v", err)
	}
	if _, err := store.Get(t.Context(), second.Mutations[0].Key); !errors.Is(err, d.ErrNotFound) {
		t.Fatalf("unconfirmed mutation: %v", err)
	}
	// Another partition can still consume its existing allocation.
	other := quotaRequest(t, store, 0, "other")
	if _, err := store.Commit(t.Context(), other); err != nil {
		t.Fatalf("independent partition: %v", err)
	}
}

func TestSQLiteEventQuotaReclaimDelay(t *testing.T) {
	snap, desc, limits := quotaFixture(t)
	desc.Namespaces[0].Commit.Events.QuotaReclaimDelay = time.Hour
	store := quotaStore(t, snap, desc, limits)
	for _, id := range []string{"first", "second"} {
		if _, err := store.Commit(t.Context(), quotaRequest(t, store, 1, id)); err != nil {
			t.Fatal(err)
		}
	}
	key := d.Key{Namespace: "records", ScopeType: topology.InternalScope, ScopeID: "0", RecordKey: "event:quota:reserve"}
	before, err := snap.Get(t.Context(), desc.ModuleID, key)
	if err != nil {
		t.Fatal(err)
	}
	if err = store.ReclaimEventQuota(t.Context(), "records", 1); err != nil {
		t.Fatal(err)
	}
	after, err := snap.Get(t.Context(), desc.ModuleID, key)
	if err != nil || before.Revision != after.Revision {
		t.Fatalf("quota reclaimed before delay: %v", err)
	}
}

func TestEventQuotaRejectsInvalidConfiguration(t *testing.T) {
	snap, desc, limits := quotaFixture(t)
	for _, tc := range []struct {
		name   string
		change func(*app.EventConfig)
	}{
		{"initial exceeds total", func(c *app.EventConfig) { c.InitialPartitionBytes = 1201 }},
		{"missing transfer", func(c *app.EventConfig) { c.QuotaTransferBytes = 0 }},
		{"missing reclaim delay", func(c *app.EventConfig) { c.QuotaReclaimDelay = 0 }},
		{"missing local pending limit", func(c *app.EventConfig) { c.MaxPendingPerSubscriberPartition = 0 }},
		{"local pending limits exceed global", func(c *app.EventConfig) { c.MaxPendingPerSubscriberPartition = 101 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := *desc.Namespaces[0].Commit.Events
			commit := *desc.Namespaces[0].Commit
			commit.Events = &cfg
			copyDesc := desc
			copyDesc.Namespaces = append([]app.ModuleDataNamespace(nil), desc.Namespaces...)
			copyDesc.Namespaces[0].Commit = &commit
			tc.change(&cfg)
			if _, err := app.NewStore(snap, snap, copyDesc, limits); !errors.Is(err, app.ErrModuleDataInvalid) {
				t.Fatalf("expected invalid configuration, got %v", err)
			}
		})
	}
}

func TestSQLiteEventQuotaReturnLostAcknowledgements(t *testing.T) {
	testEventQuotaReturnLostAcknowledgements(t, quotaFixture)
}

func testEventQuotaReturnLostAcknowledgements(t *testing.T, fixture func(*testing.T) (*routing.Snapshot, app.ModuleDataDescriptor, app.ModuleDataLimits)) {
	t.Helper()
	for _, tc := range []struct {
		name, key  string
		occurrence int
	}{
		{"reserve", "event:quota:reserve", 1},
		{"local", "event:usage", 1},
		{"finalize", "event:quota:reserve", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snap, desc, limits := fixture(t)
			// Keep automatic pruning from reclaiming before the injected failure.
			desc.Namespaces[0].Commit.Events.QuotaReclaimDelay = time.Hour
			store := quotaStore(t, snap, desc, limits)
			req := quotaRequest(t, store, 1, "first")
			for _, request := range []app.CommitRequest{req, quotaRequest(t, store, 1, "second")} {
				if _, err := store.Commit(t.Context(), request); err != nil {
					t.Fatal(err)
				}
			}
			for {
				event, err := store.NextEvent(t.Context(), "records", req.Events[0].OrderingKey, "delivery")
				if errors.Is(err, d.ErrNotFound) {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
				if err = store.AckEvent(t.Context(), "records", event.OrderingKey, "delivery", event.Sequence, event.ID); err != nil {
					t.Fatal(err)
				}
			}
			time.Sleep(2 * time.Millisecond)
			if n, err := store.PruneEvents(t.Context(), "records", req.Events[0].OrderingKey, 20); err != nil || n != 2 {
				t.Fatalf("prune %d: %v", n, err)
			}
			// Advance only the stored maintenance timestamp in this disposable DB.
			key := d.Key{Namespace: "records", ScopeType: topology.InternalScope, ScopeID: "1", RecordKey: "event:usage"}
			row, err := snap.Get(t.Context(), desc.ModuleID, key)
			if err != nil {
				t.Fatal(err)
			}
			var usage map[string]json.RawMessage
			if err = json.Unmarshal(row.Payload, &usage); err != nil {
				t.Fatal(err)
			}
			usage["QuotaUpdatedAt"], _ = json.Marshal(time.Now().Add(-2 * time.Hour).UTC())
			raw, _ := json.Marshal(usage)
			if _, err = snap.Put(t.Context(), desc.ModuleID, key, d.Value{Payload: raw, PayloadVersion: 1}, row.Revision, limits.MaxPayloadBytes, limits.MaxIndexBytes); err != nil {
				t.Fatal(err)
			}
			fault := &quotaFaultRepository{Repository: snap, key: tc.key, remaining: tc.occurrence}
			failing := quotaStore(t, fault, desc, limits)
			if err = failing.ReclaimEventQuota(t.Context(), "records", 1); !errors.Is(err, d.ErrOutcomeUnknown) {
				t.Fatalf("expected unknown outcome, got %v", err)
			}
			store = quotaStore(t, snap, desc, limits)
			if err = store.ReclaimEventQuota(t.Context(), "records", 1); err != nil {
				t.Fatal(err)
			}
			reserve, err := snap.Get(t.Context(), desc.ModuleID, d.Key{Namespace: "records", ScopeType: topology.InternalScope, ScopeID: "0", RecordKey: "event:quota:reserve"})
			if err != nil {
				t.Fatal(err)
			}
			var state struct {
				Bytes   int64
				Pending any
			}
			if json.Unmarshal(reserve.Payload, &state) != nil || state.Bytes != 1200 || state.Pending != nil {
				t.Fatalf("reserve after recovery %s", reserve.Payload)
			}
		})
	}
}
