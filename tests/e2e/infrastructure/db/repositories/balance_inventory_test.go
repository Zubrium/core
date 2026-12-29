//go:build core_test_sources

package repositories

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/domain/coordination"
	"github.com/Zubrium/core/v3/domain/topology"
	"github.com/Zubrium/core/v3/infrastructure/db/adapters/sqlite"
)

func TestSQLiteBalanceInventorySerializesRegistryChanges(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	database, err := sqlite.OpenSQLite(ctx, sqlite.SQLiteConfig{Path: filepath.Join(dir, "inventory.db"), MaxConnections: 4, BusyTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	pool := database.RelationalPool()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err = lockAdmission(ctx, tx, coordination.PartitionTaskClass); err != nil {
		t.Fatal(err)
	}
	inv := &coordination.ShardInventory{Static: []string{"system"}, Observed: []string{"system"}}
	if err = validateAdmissionInventory(ctx, tx, inv); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		done <- (ShardCatalog{Pool: pool}).Register(ctx, ShardRecord{ID: "extra", Identity: strings.Repeat("a", 64), State: ShardActive}, "qa")
	}()
	select {
	case err = <-done:
		t.Fatalf("registry change escaped admission lock: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	if err = tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err = <-done; err != nil {
		t.Fatal(err)
	}
	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err = lockAdmission(ctx, tx, coordination.PartitionTaskClass); err != nil {
		t.Fatal(err)
	}
	if err = validateAdmissionInventory(ctx, tx, inv); !errors.Is(err, topology.ErrStaleMap) {
		t.Fatalf("stale inventory accepted: %v", err)
	}
	inv.Observed = append(inv.Observed, "extra")
	if err = validateAdmissionInventory(ctx, tx, inv); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	placement := topology.Map{Generation: 1, Policy: topology.Placement{Strategy: topology.Single, Partitions: 1}, Owners: []string{"system"}}
	if err = (PlacementCatalog{Pool: pool}).Create(ctx, "test", "records", placement); err != nil {
		t.Fatal(err)
	}
	move := topology.Migration{ID: "automatic", Module: "test", Namespace: "records", Generation: 1, Source: "system", Target: "extra", Phase: topology.Copying, Automatic: true}
	payload, err := json.Marshal(move)
	if err != nil {
		t.Fatal(err)
	}
	request := coordination.WorkflowRequest{Partition: &coordination.PartitionAdmission{Actor: "qa", Attached: true}, Root: coordination.TaskRequest{Operation: &coordination.OperationRef{ID: coordination.PartitionOperation, Version: 1}, Payload: payload}}
	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err = lockAdmission(ctx, tx, coordination.PartitionTaskClass); err != nil {
		t.Fatal(err)
	}
	if err = admitPartition(ctx, tx, request); !errors.Is(err, topology.ErrPlacementProof) {
		t.Fatalf("missing inventory accepted: %v", err)
	}
	request.Partition.Inventory = inv
	if err = admitPartition(ctx, tx, request); err != nil {
		t.Fatalf("current inventory rejected: %v", err)
	}
	if err = tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	catalog := ShardCatalog{Pool: pool}
	record := ShardRecord{ID: "second", Identity: strings.Repeat("b", 64), State: ShardActive}
	if err = catalog.RegisterBalanced(ctx, record, "qa", inv); err != nil {
		t.Fatal(err)
	}
	record.ID = "third"
	if err = catalog.RegisterBalanced(ctx, record, "qa", inv); !errors.Is(err, topology.ErrStaleMap) {
		t.Fatalf("stale provisioning accepted: %v", err)
	}
	inv.Observed = append(inv.Observed, "second")
	if err = catalog.SetBalancing(ctx, "system", "qa", false); err != nil {
		t.Fatal(err)
	}
	if err = catalog.RegisterBalanced(ctx, record, "qa", inv); !errors.Is(err, ErrBalancingPaused) {
		t.Fatalf("paused provisioning accepted: %v", err)
	}
}
