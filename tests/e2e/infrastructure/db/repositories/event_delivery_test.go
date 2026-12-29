//go:build core_test_sources

package repositories

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	app "github.com/Zubrium/core/v3/application/data"
	d "github.com/Zubrium/core/v3/domain/data"
	sqlite "github.com/Zubrium/core/v3/infrastructure/db/adapters/sqlite"
)

func TestSQLiteEventDeliveryRecoveryAndIsolation(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	db, err := sqlite.OpenSQLite(ctx, sqlite.SQLiteConfig{Path: filepath.Join(dir, "delivery.db"), MaxConnections: 4, BusyTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	repo := ModuleDataRepository{Pool: db.RelationalPool()}
	limits := app.ModuleDataLimits{MaxEphemeralRecords: 1024, MaxEphemeralBytes: 64 << 20, MaxPayloadBytes: 4096, MaxIndexBytes: 1024, MaxBatchBytes: 65536, MaxPageBytes: 8192, MaxSelectors: 4, MaxSelectorValues: 8, MaxPageSize: 10, MaxBatchOperations: 20}
	desc := app.ModuleDataDescriptor{ModuleID: "engine.test", Namespaces: []app.ModuleDataNamespace{{Name: "records", Mode: app.StoragePersistent, Placement: app.Placement{Strategy: "single", Partitions: 1}, ScopeTypes: []string{"global"}, Commit: &app.CommitConfig{Operations: map[string]time.Duration{"create": time.Hour}, Events: &app.EventConfig{Subscribers: []string{"delivery"}, Retention: time.Hour, MaxPartitionBytes: 65536, MaxTotalBytes: 65536, InitialPartitionBytes: 65536, QuotaTransferBytes: 65536, QuotaReclaimDelay: time.Minute, MaxPendingPerSubscriber: 10, MaxPendingPerSubscriberPartition: 10, MaxAttempts: 2, MaxRecoveryRounds: 1, RetryDelay: time.Millisecond}}}}}
	store, err := app.NewStore(repo, repo, desc, limits)
	if err != nil {
		t.Fatal(err)
	}
	value := d.Value{Payload: []byte(`{"n":1}`), PayloadVersion: 1}
	req := app.CommitRequest{Token: app.CommitToken{OperationID: "create", Key: "first", IssuedAt: time.Now()}, Mutations: []d.Mutation{{Key: d.Key{Namespace: "records", ScopeType: "global", ScopeID: "all", RecordKey: "one"}, Value: &value}}, Events: []app.EventRequest{{OrderingKey: "a", Payload: []byte(`{}`)}, {OrderingKey: "a", Payload: []byte(`{}`)}, {OrderingKey: "b", Payload: []byte(`{}`)}}, Result: []byte(`{}`)}
	if _, err = store.Commit(ctx, req); err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	attempts := map[string][]string{}
	paused := make(chan app.EventPause, 20)
	cfg := app.EventDeliveryConfig{Namespace: "records", Subscriber: "delivery", PageSize: 10, Concurrency: 2, PollInterval: 2 * time.Millisecond, OperationTimeout: time.Second,
		Handler: func(_ context.Context, e app.DurableEvent) app.EventFailure {
			mu.Lock()
			defer mu.Unlock()
			attempts[e.OrderingKey] = append(attempts[e.OrderingKey], e.ID)
			if e.OrderingKey == "b" {
				return app.EventPermanent
			}
			if len(attempts["a"]) <= 2 {
				return app.EventTemporary
			}
			return ""
		}, RecoveryProbe: func(context.Context, string) bool { return true },
		Observe: func(error) {}, OnPaused: func(p app.EventPause) {
			select {
			case paused <- p:
			default:
			}
		}}
	run, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- store.DeliverEvents(run, cfg) }()
	for {
		mu.Lock()
		a, b := len(attempts["a"]), len(attempts["b"])
		mu.Unlock()
		_, nextErr := store.NextEvent(ctx, "records", "a", "delivery")
		_, pausedErr := store.NextEvent(ctx, "records", "b", "delivery")
		if a >= 4 && b >= 1 && errors.Is(nextErr, app.ErrModuleDataNotFound) && errors.Is(pausedErr, app.ErrEventPaused) {
			break
		}
		select {
		case <-ctx.Done():
			stop()
			t.Fatal(ctx.Err())
		case <-time.After(5 * time.Millisecond):
		}
	}
	select {
	case p := <-paused:
		if p.OrderingKey != "a" && p.OrderingKey != "b" {
			t.Fatal(p)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	stop()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if attempts["a"][0] != attempts["a"][1] || attempts["a"][1] != attempts["a"][2] || attempts["a"][2] == attempts["a"][3] || len(attempts["b"]) != 1 {
		t.Fatalf("unexpected deliveries: %v", attempts)
	}
	if _, err = store.NextEvent(ctx, "records", "b", "delivery"); !errors.Is(err, app.ErrEventPaused) {
		t.Fatalf("permanent failure resumed: %v", err)
	}
}
