//go:build core_test_sources

package repositories

import (
	"context"
	"errors"
	"strings"
	"testing"

	sqldb "github.com/Zubrium/core/v2/infrastructure/db"
)

type returningTestRow struct{ err error }

func (r returningTestRow) Scan(...any) error { return r.err }

type returningTestTx struct {
	sqldb.Tx
	queries []string
	results []error
}

func (t *returningTestTx) SupportsModuleDataReturning() bool                     { return true }
func (t *returningTestTx) NextModuleDataRevision(context.Context) (int64, error) { return 7, nil }
func (t *returningTestTx) QueryRow(_ context.Context, query string, _ ...any) sqldb.Row {
	t.queries = append(t.queries, query)
	err := t.results[0]
	t.results = t.results[1:]
	return returningTestRow{err}
}

func TestModuleDataPostgresReturning(t *testing.T) {
	for _, tc := range []struct {
		name     string
		expected int64
		results  []error
		wantErr  error
		queries  int
	}{
		{"create", 0, []error{nil}, nil, 1},
		{"update", 3, []error{nil}, nil, 1},
		{"expired-recreate", 0, []error{sqldb.ErrNoRows, nil}, nil, 2},
		{"active-conflict", 0, []error{sqldb.ErrNoRows, sqldb.ErrNoRows}, ErrModuleDataConflict, 2},
		{"stale-update", 3, []error{sqldb.ErrNoRows}, ErrModuleDataConflict, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tx := &returningTestTx{results: tc.results}
			_, err := putModuleData(context.Background(), tx, "engine", ModuleDataKey{Namespace: "records", ScopeType: "global", ScopeID: "all", RecordKey: "a"}, ModuleDataValue{}, tc.expected)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("error %v, want %v", err, tc.wantErr)
			}
			if len(tx.queries) != tc.queries {
				t.Fatalf("queries %d, want %d", len(tx.queries), tc.queries)
			}
			for _, q := range tx.queries {
				if !strings.Contains(q, " RETURNING payload,") {
					t.Fatalf("missing RETURNING: %s", q)
				}
			}
		})
	}
}
