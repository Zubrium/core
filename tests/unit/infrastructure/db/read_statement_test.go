//go:build core_test_sources

package db

import (
	"math/rand"
	"strings"
	"testing"
)

func readStatementReference(q string) bool {
	for _, c := range q {
		if c >= 128 {
			return false
		}
	}
	q = strings.TrimLeft(q, " \t\n\v\f\r")
	fields := strings.Fields(q)
	return len(fields) > 0 && strings.EqualFold(fields[0], "SELECT") && readOnlyTail(q[len(fields[0]):])
}

func TestReadStatementMatchesReference(t *testing.T) {
	cases := []string{"SELECT 1", " select nextval('x')", "SELECT setval(1)",
		"SELECT pg_notify('a','b')", "SELECTED 1", "", "SELECT\u00a01", "ſelect 1",
		"SELECT nExTvAl(1)", "SELECT pG_nOtIfY(1)", "WITH x AS (SELECT 1) SELECT * FROM x"}
	rng := rand.New(rand.NewSource(42))
	alphabet := []rune("SELECTselect nextvalSETVALpg_notify(\t\n\r_ſé")
	for i := 0; i < 10000; i++ {
		b := make([]rune, rng.Intn(80))
		for j := range b {
			b[j] = alphabet[rng.Intn(len(alphabet))]
		}
		cases = append(cases, "SELECT "+string(b))
	}
	for _, q := range cases {
		if got, want := readStatement(q), readStatementReference(q); got != want {
			t.Fatalf("%q: got %v want %v", q, got, want)
		}
	}
}

func TestReadStatementRestrictedDialect(t *testing.T) {
	for _, query := range []string{
		"SELECT count(*) FROM data.records WHERE namespace=$1",
		"SELECT EXISTS(SELECT 1 FROM t WHERE id IN ($1,$2))",
		"SELECT COALESCE(max(revision),0) FROM data.records",
		"SELECT pg_is_in_recovery(),pg_last_xact_replay_timestamp()",
		`SELECT pg_catalog.oidvectortypes(p.proargtypes) FROM pg_proc p`,
		`SELECT "column" FROM t WHERE name='it''s safe'`,
	} {
		if !readStatement(query) {
			t.Errorf("read rejected: %s", query)
		}
	}
	for _, query := range []string{
		"SELECT 1; INSERT INTO t VALUES (1)", "SELECT 1 -- comment",
		"SELECT 1 INTO t", "SELECT * FROM t FOR SHARE", "SELECT nextval ('s')",
		`SELECT "nextval"('s')`, "SELECT [count](*)", "SELECT custom.count(*)", "SELECT unknown_function()",
		"SELECT $$hidden$$", "SELECT @x:=1", "SELECT 'é'", "WITH x AS (SELECT 1) SELECT * FROM x",
	} {
		if readStatement(query) {
			t.Errorf("ambiguous SQL accepted: %s", query)
		}
	}
}

func BenchmarkReadStatement(b *testing.B) {
	const query = `SELECT s.id::text,c.id::text,p.id::text,p.name,p.active,p.can_manage_administrators,
		s.created_at,s.last_seen_at,s.idle_expires_at,s.absolute_expires_at
		FROM access.sessions s JOIN access.credentials c ON c.id=s.credential_id
		JOIN access.users p ON p.id=c.user_id WHERE s.token_hash=$1 AND s.revoked_at IS NULL`
	for _, tc := range []struct {
		name  string
		check func(string) bool
	}{{"ascii", readStatement}, {"reference", readStatementReference}} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if !tc.check(query) {
					b.Fatal("unexpected classification")
				}
			}
		})
	}
}
