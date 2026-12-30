//go:build core_test_sources

package sqlite

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/application/resource"
	"github.com/Zubrium/core/v3/infrastructure/db"
)

type testWriteGuard struct{ err error }

func (g testWriteGuard) Check(context.Context) error { return g.err }

// Waiting SQLite writers must not occupy the ordinary SQL permits needed
// by independent readers. The first writer is held deliberately.
func TestSQLiteWriterWaitDoesNotOccupySQLAdmission(t *testing.T) {
	cfg := resource.Config{
		Total: 3, PinnedConnections: 1,
		Critical:    resource.Lane{MaxConcurrent: 3, Reserved: 1, Queue: 4, Wait: time.Second},
		Interactive: resource.Lane{MaxConcurrent: 3, Reserved: 1, Queue: 4, Wait: time.Second},
		Background:  resource.Lane{MaxConcurrent: 2, Queue: 4, Wait: time.Second},
	}
	ordinary, err := resource.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer ordinary.Close()
	writer, err := resource.NewSerial(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	root := t.TempDir()
	if err := os.Chmod(root, 0700); err != nil {
		t.Fatal(err)
	}
	database, err := OpenSQLite(t.Context(), SQLiteConfig{
		Path: filepath.Join(root, "core.db"), MaxConnections: 8, BusyTimeout: 3 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	database.SetWriterAdmission(writer)
	raw := database.RelationalPool()
	held, err := raw.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	pool := db.LimitedPool{Pool: db.GuardedPool{Pool: raw, Guard: testWriteGuard{}}, Manager: ordinary}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{}, 2)
	defer func() {
		cancel()
		_ = held.Rollback(context.Background())
		for range 2 {
			<-done
		}
	}()
	for range 2 {
		go func() {
			defer func() { done <- struct{}{} }()
			tx, err := pool.Begin(ctx)
			if err == nil {
				_ = tx.Rollback(context.Background())
			}
		}()
	}
	deadline := time.Now().Add(time.Second)
	for writer.Snapshot()[1].Queued != 2 {
		if time.Now().After(deadline) {
			t.Fatal("writers did not enter the SQLite queue")
		}
		time.Sleep(time.Millisecond)
	}
	readCtx, stop := context.WithTimeout(t.Context(), 250*time.Millisecond)
	defer stop()
	var value int
	if err := pool.QueryRow(readCtx, "SELECT 1").Scan(&value); err != nil || value != 1 {
		t.Fatalf("independent read blocked by queued writers: value=%d error=%v", value, err)
	}
}

func TestSQLiteWriteAdmissionReleasesOnFailure(t *testing.T) {
	cfg := resource.Config{
		Total: 3, PinnedConnections: 1,
		Critical:    resource.Lane{MaxConcurrent: 3, Reserved: 1, Queue: 4, Wait: time.Second},
		Interactive: resource.Lane{MaxConcurrent: 3, Reserved: 1, Queue: 4, Wait: time.Second},
		Background:  resource.Lane{MaxConcurrent: 2, Queue: 4, Wait: time.Second},
	}
	ordinary, err := resource.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer ordinary.Close()
	writer, err := resource.NewSerial(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	root := t.TempDir()
	if err := os.Chmod(root, 0700); err != nil {
		t.Fatal(err)
	}
	database, err := OpenSQLite(t.Context(), SQLiteConfig{
		Path: filepath.Join(root, "core.db"), MaxConnections: 8, BusyTimeout: 3 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	database.SetWriterAdmission(writer)
	denied := errors.New("write fenced")
	pool := db.LimitedPool{Pool: db.GuardedPool{Pool: database.RelationalPool(), Guard: testWriteGuard{denied}}, Manager: ordinary}
	if _, err := pool.Exec(t.Context(), "CREATE TABLE denied (id INTEGER)"); !errors.Is(err, denied) {
		t.Fatalf("expected guard failure, got %v", err)
	}
	conn, err := pool.Acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	if _, err := conn.Exec(t.Context(), "CREATE TABLE denied (id INTEGER)"); !errors.Is(err, denied) {
		t.Fatalf("expected pinned guard failure, got %v", err)
	}
	tx, err := conn.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(t.Context(), "CREATE TABLE denied (id INTEGER)"); !errors.Is(err, denied) {
		t.Fatalf("expected transaction guard failure, got %v", err)
	}
	if err := tx.Rollback(t.Context()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 250*time.Millisecond)
	defer cancel()
	allowed := db.LimitedPool{Pool: database.RelationalPool(), Manager: ordinary}
	if _, err := allowed.Exec(ctx, "CREATE TABLE allowed (id INTEGER)"); err != nil {
		t.Fatalf("writer reservation leaked: %v", err)
	}
	var releases []func()
	defer func() {
		for _, release := range releases {
			release()
		}
	}()
	for _, class := range []resource.Class{resource.Critical, resource.Interactive, resource.Background} {
		release, err := ordinary.Acquire(t.Context(), class)
		if err != nil {
			t.Fatal(err)
		}
		releases = append(releases, release)
	}
	waitCtx, stop := context.WithCancel(t.Context())
	defer stop()
	done := make(chan error, 1)
	go func() {
		tx, err := allowed.Begin(waitCtx)
		if err == nil {
			_ = tx.Rollback(context.Background())
		}
		done <- err
	}()
	deadline := time.Now().Add(time.Second)
	for ordinary.Snapshot()[1].Queued != 1 {
		if time.Now().After(deadline) {
			t.Fatal("transaction did not wait for ordinary admission")
		}
		time.Sleep(time.Millisecond)
	}
	stop()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancellation, got %v", err)
	}
	for _, release := range releases {
		release()
	}
	releases = nil
	check, finish := context.WithTimeout(t.Context(), 250*time.Millisecond)
	defer finish()
	if _, err := allowed.Exec(check, "INSERT INTO allowed VALUES (1)"); err != nil {
		t.Fatalf("cancelled admission leaked writer reservation: %v", err)
	}
}
