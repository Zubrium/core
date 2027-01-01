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

func TestMariaCachedPlansBindEachCall(t *testing.T) {
	query := `SELECT $2::jsonb, $1::text, $2::jsonb FROM access.users`
	for _, value := range []string{"first", "second"} {
		_, args, err := rewriteMariaSQL(query, []any{value, []byte(value)})
		if err != nil || !reflect.DeepEqual(args, []any{value, value, value}) {
			t.Fatalf("bound arguments: %#v, %v", args, err)
		}
	}
	for _, values := range [][]string{{"a"}, {"b", "c"}, {}} {
		_, args, err := rewriteMariaSQL(`SELECT id FROM files.objects WHERE id=ANY($1::text[])`, []any{values})
		if err != nil || len(args) != len(values) {
			t.Fatalf("array: %#v, %v", args, err)
		}
	}
	if _, _, err := rewriteMariaSQL(query, nil); err == nil {
		t.Fatal("missing arguments accepted")
	}
}

func BenchmarkMariaRewriteSQL(b *testing.B) {
	const query = `SELECT s.id::text,p.id::text,p.name FROM access.sessions s JOIN access.credentials c ON c.id=s.credential_id JOIN access.users p ON p.id=c.user_id WHERE s.token_hash=$1 AND s.revoked_at IS NULL`
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, _, err := rewriteMariaSQL(query, []any{[]byte("digest")}); err != nil {
			b.Fatal(err)
		}
	}
}
