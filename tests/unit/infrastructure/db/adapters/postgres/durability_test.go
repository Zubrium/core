//go:build core_test_sources

package postgres

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
)

type durabilityRow struct {
	values [3]string
	err    error
}

func (r durabilityRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	for i, value := range r.values {
		*dest[i].(*string) = value
	}
	return nil
}

type durabilityQuery struct{ row durabilityRow }

func (q durabilityQuery) QueryRow(_ context.Context, sql string, _ ...any) pgx.Row {
	if !strings.Contains(sql, "current_setting('fsync')") ||
		!strings.Contains(sql, "current_setting('full_page_writes')") ||
		!strings.Contains(sql, "current_setting('synchronous_commit')") {
		panic("incomplete durability query")
	}
	return q.row
}

func TestPostgreSQLDurabilitySettings(t *testing.T) {
	failure := errors.New("unavailable")
	for _, tc := range []struct {
		name string
		row  durabilityRow
		ok   bool
	}{
		{"default", durabilityRow{values: [3]string{"on", "on", "on"}}, true},
		{"local only", durabilityRow{values: [3]string{"on", "on", "local"}}, false},
		{"remote apply", durabilityRow{values: [3]string{"on", "on", "remote_apply"}}, true},
		{"remote write only", durabilityRow{values: [3]string{"on", "on", "remote_write"}}, false},
		{"no fsync", durabilityRow{values: [3]string{"off", "on", "on"}}, false},
		{"no page writes", durabilityRow{values: [3]string{"on", "off", "on"}}, false},
		{"async commit", durabilityRow{values: [3]string{"on", "on", "off"}}, false},
		{"unknown setting", durabilityRow{values: [3]string{"on", "on", ""}}, false},
		{"inspection failed", durabilityRow{err: failure}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := VerifyDurability(context.Background(), durabilityQuery{tc.row})
			if (err == nil) != tc.ok || (tc.row.err != nil && !errors.Is(err, failure)) {
				t.Fatalf("unexpected result: %v", err)
			}
		})
	}
}
