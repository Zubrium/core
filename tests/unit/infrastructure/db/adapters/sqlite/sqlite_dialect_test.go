//go:build core_test_sources

package sqlite

import (
	"reflect"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestRewritePostgreSQLRepositorySQL(t *testing.T) {
	id := uuid.MustParse("032edb40-e380-457b-9323-d9481ec0fb6c")
	gotSQL, gotArgs, err := rewriteSQL(`SELECT u.id::text FROM access.users u WHERE u.id=$1 AND u.profile=$2::jsonb FOR SHARE`, []any{id, []byte(`{"ready":true}`)})
	if err != nil {
		t.Fatal(err)
	}
	if want := `SELECT u.id FROM access_users u WHERE u.id=? AND u.profile=?`; gotSQL != want {
		t.Fatalf("SQL = %q, want %q", gotSQL, want)
	}
	if want := []any{id.String(), `{"ready":true}`}; !reflect.DeepEqual(gotArgs, want) {
		t.Fatalf("args = %#v, want %#v", gotArgs, want)
	}
}

func TestRewritePostgreSQLArraysAndLocks(t *testing.T) {
	one := uuid.MustParse("032edb40-e380-457b-9323-d9481ec0fb6c")
	two := uuid.MustParse("6c2a75fb-b695-4ced-8ad3-6dd81cdd7afe")
	gotSQL, gotArgs, err := rewriteSQL(`SELECT id FROM files.objects WHERE id=ANY($1::uuid[]) AND group_key<>ALL($2::text[]) FOR UPDATE SKIP LOCKED`, []any{[]uuid.UUID{one, two}, []string{"admin", "editor"}})
	if err != nil {
		t.Fatal(err)
	}
	if want := `SELECT id FROM files_objects WHERE id IN (?,?) AND group_key NOT IN (?,?)`; gotSQL != want {
		t.Fatalf("SQL = %q, want %q", gotSQL, want)
	}
	wantArgs := []any{one.String(), two.String(), "admin", "editor"}
	if !reflect.DeepEqual(gotArgs, wantArgs) {
		t.Fatalf("args = %#v, want %#v", gotArgs, wantArgs)
	}
	emptySQL, emptyArgs, err := rewriteSQL(`SELECT id FROM files.objects WHERE id=ANY($1::uuid[])`, []any{[]uuid.UUID{}})
	if err != nil {
		t.Fatal(err)
	}
	if want := `SELECT id FROM files_objects WHERE id IN (SELECT NULL WHERE 0)`; emptySQL != want || len(emptyArgs) != 0 {
		t.Fatalf("empty array = %q %#v", emptySQL, emptyArgs)
	}
}

func TestRewritePostgreSQLFunctionsAndQuotedText(t *testing.T) {
	gotSQL, gotArgs, err := rewriteSQL(`SELECT '$1::text access.users',clock_timestamp()+($1::bigint*interval '1 microsecond'),now()`, []any{int64(2500)})
	if err != nil {
		t.Fatal(err)
	}
	if want := `SELECT '$1::text access.users',core_add_duration(core_now(),?,'microseconds'),core_now()`; gotSQL != want {
		t.Fatalf("SQL = %q, want %q", gotSQL, want)
	}
	if want := []any{int64(2500)}; !reflect.DeepEqual(gotArgs, want) {
		t.Fatalf("args = %#v, want %#v", gotArgs, want)
	}
}

func TestSQLitePersistentTimestampPortablePrecision(t *testing.T) {
	input := time.Date(2025, 1, 1, 0, 0, 0, 123456789, time.UTC)
	if got := FormatSQLiteTime(input); got != "2025-01-01T00:00:00.123456000Z" {
		t.Fatalf("timestamp = %s", got)
	}
}

func BenchmarkSQLiteRewriteSQL(b *testing.B) {
	const query = `SELECT s.id::text,c.id::text,p.id::text,p.name,p.active,p.can_manage_administrators,
		s.created_at,s.last_seen_at,s.idle_expires_at,s.absolute_expires_at
		FROM access.sessions s JOIN access.credentials c ON c.id=s.credential_id
		JOIN access.users p ON p.id=c.user_id WHERE s.token_hash=$1 AND s.revoked_at IS NULL`
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, _, err := rewriteSQL(query, []any{[]byte("digest")}); err != nil {
			b.Fatal(err)
		}
	}
}

func TestSQLiteRewriteKeywordVariants(t *testing.T) {
	for _, tc := range []struct{ query, want string }{
		{"SELECT NoW(), CLOCK_TIMESTAMP()", "SELECT core_now(), core_now()"},
		{"SELECT LeAsT(1,2), GrEaTeSt(1,2)", "SELECT MIN(1,2), MAX(1,2)"},
		{"SELECT pg_notify('x','y')", "SELECT 1"},
		{"SELECT 'now()' AS value, NoW()", "SELECT 'now()' AS value, core_now()"},
	} {
		got, args, err := rewriteSQL(tc.query, nil)
		if err != nil || got != tc.want || len(args) != 0 {
			t.Fatalf("%q: got %q %#v %v", tc.query, got, args, err)
		}
	}
}

func TestSQLiteCachedPlansBindEachCall(t *testing.T) {
	query := `SELECT $2::jsonb, $1::text, $2::jsonb FROM access.users`
	for _, value := range []string{"first", "second"} {
		_, args, err := rewriteSQL(query, []any{value, []byte(value)})
		if err != nil || !reflect.DeepEqual(args, []any{value, value, value}) {
			t.Fatalf("bound arguments: %#v, %v", args, err)
		}
	}
	for _, values := range [][]string{{"a"}, {"b", "c"}, {}} {
		_, args, err := rewriteSQL(`SELECT id FROM files.objects WHERE id=ANY($1::text[])`, []any{values})
		if err != nil || len(args) != len(values) {
			t.Fatalf("array: %#v, %v", args, err)
		}
	}
	if _, _, err := rewriteSQL(query, nil); err == nil {
		t.Fatal("missing arguments accepted")
	}
}
