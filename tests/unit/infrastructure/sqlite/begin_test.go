//go:build core_test_sources

package sqlite

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Zubrium/core/infrastructure/sqlstore"
)

func TestSQLiteWriterGateHonorsTimeoutAndCancellation(t *testing.T) {
	db := &Database{busyTimeout: 15 * time.Millisecond, writerGate: make(chan struct{}, 1)}
	release, err := db.acquireWriter(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.acquireWriter(context.Background()); !errors.Is(err, sqlstore.ErrBusy) {
		t.Fatalf("timeout: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := db.acquireWriter(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel: %v", err)
	}
	release()
	release, err = db.acquireWriter(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	release()
}
