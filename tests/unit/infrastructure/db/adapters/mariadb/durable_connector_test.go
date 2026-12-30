//go:build core_test_sources

package mariadb

import (
	"context"
	"database/sql/driver"
	"errors"
	"io"
	"testing"
)

type testDurableConnector struct{ conn *testDurableConn }

func (c testDurableConnector) Connect(context.Context) (driver.Conn, error) { return c.conn, nil }
func (c testDurableConnector) Driver() driver.Driver                        { return nil }

type testDurableConn struct {
	values                      []driver.Value
	queryErr, readErr, closeErr error
	closed, rowsClosed          bool
}

func (c *testDurableConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("unexpected prepare")
}
func (c *testDurableConn) Close() error              { c.closed = true; return nil }
func (c *testDurableConn) Begin() (driver.Tx, error) { return nil, errors.New("unexpected begin") }
func (c *testDurableConn) QueryContext(_ context.Context, q string, _ []driver.NamedValue) (driver.Rows, error) {
	if q != durabilitySQL {
		return nil, errors.New("unexpected query")
	}
	if c.queryErr != nil {
		return nil, c.queryErr
	}
	return testDurableRows{c}, nil
}

type testDurableRows struct{ conn *testDurableConn }

func (r testDurableRows) Columns() []string { return []string{"flush", "binlog", "sync"} }
func (r testDurableRows) Close() error      { r.conn.rowsClosed = true; return r.conn.closeErr }
func (r testDurableRows) Next(dest []driver.Value) error {
	if r.conn.readErr != nil {
		return r.conn.readErr
	}
	if len(r.conn.values) != len(dest) {
		return io.EOF
	}
	copy(dest, r.conn.values)
	return nil
}

func TestDurableMariaDBConnector(t *testing.T) {
	failure := errors.New("unavailable")
	for _, tc := range []struct {
		name           string
		conn           testDurableConn
		ok, rowsClosed bool
	}{
		{"unsigned settings", testDurableConn{values: []driver.Value{uint64(1), uint64(1), uint64(1)}}, true, true},
		{"text settings", testDurableConn{values: []driver.Value{[]byte("1"), "0", int64(0)}}, true, true},
		{"unsafe redo", testDurableConn{values: []driver.Value{int64(2), int64(1), int64(1)}}, false, true},
		{"unsafe binlog", testDurableConn{values: []driver.Value{int64(1), int64(1), int64(0)}}, false, true},
		{"invalid value", testDurableConn{values: []driver.Value{nil, int64(1), int64(1)}}, false, true},
		{"unsigned overflow", testDurableConn{values: []driver.Value{uint64(1) << 63, int64(1), int64(1)}}, false, true},
		{"query failed", testDurableConn{queryErr: failure}, false, false},
		{"read failed", testDurableConn{readErr: failure}, false, true},
		{"close failed", testDurableConn{values: []driver.Value{int64(1), int64(1), int64(1)}, closeErr: failure}, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn, err := (durableConnector{testDurableConnector{&tc.conn}}).Connect(context.Background())
			if (err == nil) != tc.ok || (conn != nil) != tc.ok ||
				tc.conn.closed == tc.ok || tc.conn.rowsClosed != tc.rowsClosed {
				t.Fatalf("connection=%v closed=%v rowsClosed=%v error=%v", conn != nil, tc.conn.closed, tc.conn.rowsClosed, err)
			}
		})
	}
}
