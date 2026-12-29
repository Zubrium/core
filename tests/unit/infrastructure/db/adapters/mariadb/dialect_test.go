//go:build core_test_sources

package mariadb

import (
	"reflect"
	"testing"
)

func TestMariaRewriteRepeated(t *testing.T) {
	tests := []struct {
		query string
		args  []any
		want  string
		bound []any
	}{
		{`SELECT now(), $1::text FROM access.users WHERE name=$2`,
			[]any{"a", "b"}, `SELECT UTC_TIMESTAMP(6), ? FROM access_users WHERE name=?`, []any{"a", "b"}},
		{`SELECT '$1 now()' AS literal, $1::bigint`,
			[]any{int64(7)}, `SELECT '$1 now()' AS literal, ?`, []any{int64(7)}},
		{`INSERT INTO data.records (record_key) VALUES ($1) ON CONFLICT (record_key) DO NOTHING`,
			[]any{"key"}, `INSERT INTO data_records (record_key) VALUES (?) ON DUPLICATE KEY UPDATE record_key=record_key`, []any{"key"}},
		{`SELECT record_key FROM data.records WHERE record_key=ANY($1::text[])`,
			[]any{[]string{"a", "b"}}, `SELECT record_key FROM data_records WHERE record_key IN (?,?)`, []any{"a", "b"}},
	}
	for _, tc := range tests {
		for i := 0; i < 10; i++ {
			got, bound, err := rewriteMariaSQL(tc.query, tc.args)
			if err != nil || got != tc.want || !reflect.DeepEqual(bound, tc.bound) {
				t.Fatalf("query %q: got %q %#v %v", tc.query, got, bound, err)
			}
		}
	}
}
