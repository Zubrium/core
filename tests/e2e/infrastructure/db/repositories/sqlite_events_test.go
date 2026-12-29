//go:build core_test_sources

package repositories

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	app "github.com/Zubrium/core/v3/application/data"
	d "github.com/Zubrium/core/v3/domain/data"
	sqlite "github.com/Zubrium/core/v3/infrastructure/db/adapters/sqlite"
)

func TestSQLiteDurableEventsOrderingQuotaAndRestart(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	cfg := sqlite.SQLiteConfig{Path: filepath.Join(dir, "events.db"), MaxConnections: 4, BusyTimeout: 2 * time.Second}
	limits := app.ModuleDataLimits{MaxEphemeralRecords: 1024, MaxEphemeralBytes: 64 << 20, MaxPayloadBytes: 4096, MaxIndexBytes: 1024, MaxBatchBytes: 65536, MaxPageBytes: 8192, MaxSelectors: 4, MaxSelectorValues: 8, MaxPageSize: 10, MaxBatchOperations: 20}
	desc := app.ModuleDataDescriptor{ModuleID: "engine.test", Namespaces: []app.ModuleDataNamespace{{Name: "records", Mode: app.StoragePersistent, Placement: app.Placement{Strategy: "single", Partitions: 1}, ScopeTypes: []string{"global"}, Commit: &app.CommitConfig{Operations: map[string]time.Duration{"create": time.Hour}, Events: &app.EventConfig{Subscribers: []string{"delivery", "audit"}, Retention: 20 * time.Millisecond, MaxPartitionBytes: 65536, MaxTotalBytes: 65536, InitialPartitionBytes: 65536, QuotaTransferBytes: 65536, QuotaReclaimDelay: time.Minute, MaxPendingPerSubscriber: 2, MaxPendingPerSubscriberPartition: 2, MaxAttempts: 2, MaxRecoveryRounds: 1, RetryDelay: time.Millisecond}}}}}
	open := func() (*sqlite.SQLiteDatabase, *app.Store) {
		t.Helper()
		db, err := sqlite.OpenSQLite(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		repo := ModuleDataRepository{Pool: db.RelationalPool()}
		store, err := app.NewStore(repo, repo, desc, limits)
		if err != nil {
			t.Fatal(err)
		}
		return db, store
	}
	db, store := open()
	key := d.Key{Namespace: "records", ScopeType: "global", ScopeID: "a", RecordKey: "one"}
	value := d.Value{Payload: []byte(`{"n":1}`), PayloadVersion: 1}
	req := app.CommitRequest{Token: app.CommitToken{OperationID: "create", Key: "first", IssuedAt: time.Now()}, Mutations: []d.Mutation{{Key: key, Value: &value}}, Events: []app.EventRequest{{OrderingKey: "a", Payload: []byte(`{"n":1}`)}, {OrderingKey: "a", Payload: []byte(`{"n":2}`)}, {OrderingKey: "b", Payload: []byte(`{"n":3}`)}}, Result: []byte(`{"ok":true}`)}
	// The subscriber budget counts all events in the partition.
	if _, err := store.Commit(ctx, req); !errors.Is(err, d.ErrLimit) {
		t.Fatalf("quota: %v", err)
	}
	if _, err := store.Get(ctx, key); !errors.Is(err, d.ErrNotFound) {
		t.Fatalf("partial commit: %v", err)
	}
	req.Events = req.Events[:2]
	if _, err := store.Commit(ctx, req); err != nil {
		t.Fatal(err)
	}
	first, err := store.NextEvent(ctx, "records", "a", "delivery")
	if err != nil || first.Sequence != 1 {
		t.Fatalf("first=%+v err=%v", first, err)
	}
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	db, store = open()
	defer func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	}()
	replay, err := store.NextEvent(ctx, "records", "a", "delivery")
	if err != nil || replay.ID != first.ID {
		t.Fatalf("redelivery=%+v err=%v", replay, err)
	}
	if err = store.AckEvent(ctx, "records", "a", "delivery", 2, "wrong"); !errors.Is(err, d.ErrConflict) {
		t.Fatalf("skip: %v", err)
	}
	if err = store.AckEvent(ctx, "records", "a", "delivery", 1, first.ID); err != nil {
		t.Fatal(err)
	}
	second, err := store.NextEvent(ctx, "records", "a", "delivery")
	if err != nil || second.Sequence != 2 {
		t.Fatalf("second=%+v err=%v", second, err)
	}
	if err = store.AckEvent(ctx, "records", "a", "delivery", 2, second.ID); err != nil {
		t.Fatal(err)
	}
	if n, err := store.PruneEvents(ctx, "records", "a", 10); err != nil || n != 0 {
		t.Fatalf("unacked prune %d %v", n, err)
	}
	for _, event := range []app.DurableEvent{first, second} {
		if err = store.AckEvent(ctx, "records", "a", "audit", event.Sequence, event.ID); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(25 * time.Millisecond)
	if n, err := store.PruneEvents(ctx, "records", "a", 10); err != nil || n != 2 {
		t.Fatalf("prune %d %v", n, err)
	}
	if _, err = store.NextEvent(ctx, "records", "a", "delivery"); !errors.Is(err, d.ErrNotFound) {
		t.Fatalf("empty: %v", err)
	}
	key.RecordKey = "two"
	req.Token.Key = "second"
	req.Mutations = []d.Mutation{{Key: key, Value: &value}}
	req.Events = req.Events[:1]
	if _, err = store.Commit(ctx, req); err != nil {
		t.Fatal(err)
	}
	third, err := store.NextEvent(ctx, "records", "a", "delivery")
	if err != nil || third.Sequence != 3 {
		t.Fatalf("third=%+v err=%v", third, err)
	}
	if err = store.FailEvent(ctx, "records", "a", "delivery", third.Sequence, third.ID, app.EventPermanent); err != nil {
		t.Fatal(err)
	}
	if _, err = store.NextEvent(ctx, "records", "a", "delivery"); !errors.Is(err, app.ErrEventPaused) {
		t.Fatalf("paused: %v", err)
	}
	if err = store.ResumeEvent(ctx, "records", "a", "delivery", false); !errors.Is(err, app.ErrEventPaused) {
		t.Fatalf("automatic permanent resume: %v", err)
	}
	if err = store.ResumeEvent(ctx, "records", "a", "delivery", true); err != nil {
		t.Fatal(err)
	}
	resumed, err := store.NextEvent(ctx, "records", "a", "delivery")
	if err != nil || resumed.ID != third.ID {
		t.Fatalf("resume: %+v %v", resumed, err)
	}
	if err = store.FailEvent(ctx, "records", "a", "delivery", third.Sequence, third.ID, app.EventTemporary); err != nil {
		t.Fatal(err)
	}
	time.Sleep(2 * time.Millisecond)
	if err = store.FailEvent(ctx, "records", "a", "delivery", third.Sequence, third.ID, app.EventTemporary); err != nil {
		t.Fatal(err)
	}
	if err = store.ResumeEvent(ctx, "records", "a", "delivery", false); err != nil {
		t.Fatal(err)
	}

}
