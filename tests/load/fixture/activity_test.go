//go:build core_load_harness && core_test_sources

package fixture

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"

	core "github.com/Zubrium/core/v3/presentation/lib"
)

type diagnosticDriver struct{}
type diagnosticConn struct{ fail bool }
type diagnosticRows struct {
	columns []string
	values  []driver.Value
	done    bool
}

func (diagnosticDriver) Open(name string) (driver.Conn, error) {
	return diagnosticConn{fail: name == "unavailable"}, nil
}
func (diagnosticConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("unexpected prepare")
}
func (diagnosticConn) Close() error              { return nil }
func (diagnosticConn) Begin() (driver.Tx, error) { return nil, errors.New("unexpected transaction") }
func (c diagnosticConn) QueryContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	if strings.Contains(query, "FILTER") && c.fail {
		return nil, errors.New("sensitive database error")
	}
	if strings.Contains(query, "FILTER") {
		return &diagnosticRows{columns: []string{"active", "lock", "lwlock", "io", "client", "idle_tx", "age"}, values: []driver.Value{int64(4), int64(2), int64(5), int64(1), int64(6), int64(3), int64(5000)}}, nil
	}
	if strings.Contains(query, "pg_stat_activity") {
		return &diagnosticRows{columns: []string{"count"}, values: []driver.Value{int64(8)}}, nil
	}
	return &diagnosticRows{columns: []string{"queued", "running", "expired", "age"}, values: []driver.Value{int64(1), int64(2), int64(0), float64(3)}}, nil
}
func (r *diagnosticRows) Columns() []string { return r.columns }
func (r *diagnosticRows) Close() error      { return nil }
func (r *diagnosticRows) Next(dest []driver.Value) error {
	if r.done {
		return io.EOF
	}
	r.done = true
	copy(dest, r.values)
	return nil
}

func init() { sql.Register("core-load-activity-test", diagnosticDriver{}) }

func TestPostgresActivityDiagnostics(t *testing.T) {
	db, err := sql.Open("core-load-activity-test", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	f := &Fixture{observer: db, cfg: core.RuntimeConfig{Database: core.DatabaseConfig{Type: core.DatabaseTypePostgres}}}
	result := map[string]any{}
	f.databaseMetrics(result)
	for key, want := range map[string]int64{"postgres_active": 4, "postgres_wait_lock": 2, "postgres_wait_io": 1, "postgres_wait_lwlock": 5, "postgres_active_wait_client": 6, "postgres_idle_in_transaction": 3, "postgres_oldest_transaction_ms": 5000} {
		if result[key] != want {
			t.Errorf("%s = %v; want %d", key, result[key], want)
		}
	}
}

func TestPostgresActivityUnavailableDoesNotExposeError(t *testing.T) {
	db, err := sql.Open("core-load-activity-test", "unavailable")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	f := &Fixture{observer: db, cfg: core.RuntimeConfig{Database: core.DatabaseConfig{Type: core.DatabaseTypePostgres}}}
	result := map[string]any{}
	f.databaseMetrics(result)
	if result["postgres_activity"] != "unavailable" {
		t.Fatalf("status: %v", result["postgres_activity"])
	}
	if _, ok := result["postgres_wait_lock"]; ok {
		t.Fatal("unavailable statistic presented as measured")
	}
	for _, v := range result {
		if strings.Contains(fmt.Sprint(v), "sensitive database error") {
			t.Fatal("raw database error exposed")
		}
	}
}
