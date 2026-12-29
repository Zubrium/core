//go:build core_test_sources

package db

import (
	"math/rand"
	"testing"
)

func TestReadStatementMatchesUnicodeReference(t *testing.T) {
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
		if got, want := readStatement(q), readStatementUnicode(q); got != want {
			t.Fatalf("%q: got %v want %v", q, got, want)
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
	}{{"ascii", readStatement}, {"reference", readStatementUnicode}} {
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
