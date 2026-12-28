//go:build core_test_sources

package repositories

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	appcoord "github.com/Zubrium/core/v3/application/coordination"
)

// This experiment uses only its dedicated, preflight-verified disposable DB.
// A held PostgreSQL row lock is a controlled hypothesis, not proof of the
// cause of any particular production or CI failure.
func TestDisposablePostgresHeartbeatRowLockRecovery(t *testing.T) {
	pool := openDisposablePool(t, "TEST_COORDINATOR_HEARTBEAT_DATABASE_URL")
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	if err := migrateForTest(t, ctx, pool); err != nil {
		t.Fatal(err)
	}
	instance, err := appcoord.StartInstance(ctx, CoordinatorStore{Pool: pool}, appcoord.InstanceConfig{Fingerprint: strings.Repeat("a", 64), LeaseDuration: 6 * time.Second, HeartbeatInterval: time.Second, WorkflowRetention: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		closeCtx, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if err := instance.Close(closeCtx); err != nil && !errors.Is(err, context.Canceled) {
			t.Error(err)
		}
	}()
	var before time.Time
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err = tx.QueryRow(ctx, `UPDATE coordination.instances SET lease_until=lease_until WHERE instance_id=$1 RETURNING lease_until`, instance.ID()).Scan(&before); err != nil {
		t.Fatal(err)
	}
	select {
	case <-time.After(2500 * time.Millisecond):
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if !instance.Ready() {
		t.Fatal("instance failed before the confirmed lease window elapsed")
	}
	if err = tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	deadline := time.NewTimer(4 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		var after time.Time
		if err = pool.QueryRow(ctx, `SELECT lease_until FROM coordination.instances WHERE instance_id=$1`, instance.ID()).Scan(&after); err != nil {
			t.Fatal(err)
		}
		if after.After(before) {
			break
		}
		select {
		case failure := <-instance.Errors():
			t.Fatalf("unexpected heartbeat failure: %v", failure)
		case <-deadline.C:
			t.Fatal("lease did not renew after releasing lock")
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-ticker.C:
		}
	}
	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if _, err = tx.Exec(ctx, `UPDATE coordination.instances SET lease_until=lease_until WHERE instance_id=$1`, instance.ID()); err != nil {
		t.Fatal(err)
	}
	select {
	case failure := <-instance.Errors():
		if failure == nil {
			t.Fatal("missing failure after exhausted lease budget")
		}
	case <-time.After(8 * time.Second):
		t.Fatal("instance did not fail closed during prolonged lock")
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if instance.Ready() {
		t.Fatal("instance remained ready after lease failure")
	}
	if err = tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if instance.Ready() {
		t.Fatal("old instance resurrected after the lock was released")
	}
}
