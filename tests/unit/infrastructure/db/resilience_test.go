//go:build core_test_sources

package db

import (
	"context"
	"errors"
	"testing"

	"github.com/Zubrium/core/v3/domain/topology"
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
