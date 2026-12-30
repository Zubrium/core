//go:build core_test_sources

package db

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	"github.com/Zubrium/core/v3/domain/topology"
	_ "modernc.org/sqlite"
)

type deniedGuard struct{}

func (deniedGuard) Check(context.Context) error { return topology.ErrPlacementProof }

type guardTestPool struct {
	Pool
	tx *guardTestTx
}

func (p guardTestPool) Begin(context.Context) (Tx, error) { return p.tx, nil }

type guardTestTx struct {
	Tx
	committed, rolledBack bool
}

func (t *guardTestTx) Commit(context.Context) error   { t.committed = true; return nil }
func (t *guardTestTx) Rollback(context.Context) error { t.rolledBack = true; return nil }

func TestGuardedPoolRejectsWritesButAllowsReadTransactions(t *testing.T) {
	ctx := context.Background()
	tx := &guardTestTx{}
	p := GuardedPool{Pool: guardTestPool{tx: tx}, Guard: deniedGuard{}}
	if _, err := p.Exec(ctx, "UPDATE x SET y=1"); !errors.Is(err, topology.ErrPlacementProof) {
		t.Fatalf("write: %v", err)
	}
	read, err := p.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err = read.Commit(ctx); err != nil || !tx.committed {
		t.Fatalf("read commit: %v", err)
	}
	tx = &guardTestTx{}
	p.Pool = guardTestPool{tx: tx}
	write, err := p.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = write.Exec(ctx, "UPDATE x SET y=1"); !errors.Is(err, topology.ErrPlacementProof) {
		t.Fatalf("transaction write: %v", err)
	}
	if err = write.Rollback(ctx); err != nil || !tx.rolledBack {
		t.Fatalf("rollback: %v", err)
	}
	if err := p.QueryRow(ctx, "INSERT INTO x VALUES (1) RETURNING x").Scan(); !errors.Is(err, topology.ErrPlacementProof) {
		t.Fatalf("returning write: %v", err)
	}
}

type guardSQLPool struct {
	Pool
	db *sql.DB
}

func (p guardSQLPool) QueryRow(ctx context.Context, query string, args ...any) Row {
	return p.db.QueryRowContext(ctx, query, args...)
}

func TestGuardedPoolCannotWriteThroughSelect(t *testing.T) {
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if _, err = db.Exec("CREATE TABLE t(x INTEGER)"); err != nil {
		t.Fatal(err)
	}
	p := GuardedPool{Pool: guardSQLPool{db: db}, Guard: deniedGuard{}}
	var n int
	for _, query := range []string{
		"SELECT 1; INSERT INTO t VALUES (7)",
		"SELECT 1 INTO new_table",
		"SELECT nextval ('sequence')",
		`SELECT "setval"('sequence', 1)`,
		"SELECT [setval](1)",
		"SELECT data.ensure_revision_floor(1)",
		"SELECT arbitrary_function()",
		"SELECT 1 /* comment */",
		"SELECT x FROM t FOR UPDATE",
	} {
		if err = p.QueryRow(t.Context(), query).Scan(&n); !errors.Is(err, topology.ErrPlacementProof) {
			t.Errorf("query %q was not guarded: %v", query, err)
		}
	}
	if err = p.QueryRow(t.Context(), "SELECT count(*) FROM t").Scan(&n); err != nil || n != 0 {
		t.Fatalf("read or stored rows: count=%d err=%v", n, err)
	}
}
