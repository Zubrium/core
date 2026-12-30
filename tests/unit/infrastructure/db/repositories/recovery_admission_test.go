//go:build core_test_sources

package repositories

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	sqldb "github.com/Zubrium/core/v3/infrastructure/db"
	"github.com/google/uuid"
)

type recoveryAdmissionPool struct {
	sqldb.Pool
	staged   bool
	failure  error
	attempts int
}

type recoveryAdmissionRows struct {
	sqldb.Rows
	staged, present bool
}

func (r *recoveryAdmissionRows) Next() bool { present := r.present; r.present = false; return present }
func (r *recoveryAdmissionRows) Scan(dest ...any) error {
	*dest[0].(*uuid.UUID) = uuid.MustParse("00000000-0000-0000-0000-000000000001")
	*dest[1].(*string) = "00000000-0000-0000-0000-000000000002"
	if !r.staged {
		*dest[2].(*string) = "pending"
	}
	return nil
}
func (*recoveryAdmissionRows) Err() error   { return nil }
func (*recoveryAdmissionRows) Close() error { return nil }
func (p *recoveryAdmissionPool) Query(_ context.Context, query string, _ ...any) (sqldb.Rows, error) {
	staged := strings.Contains(query, "uploads.staged")
	return &recoveryAdmissionRows{staged: staged, present: staged == p.staged}, nil
}
func (p *recoveryAdmissionPool) Acquire(context.Context) (sqldb.Conn, error) {
	p.attempts++
	return nil, p.failure
}

type unusedRecoveryStore struct{ ObjectWriter }

func TestRecoveryDefersOnAdmissionOverload(t *testing.T) {
	for _, staged := range []bool{false, true} {
		pool := &recoveryAdmissionPool{staged: staged, failure: sqldb.ErrOverloaded}
		if err := RecoverPending(t.Context(), pool, unusedRecoveryStore{}, time.Now(), 10); err != nil || pool.attempts != 1 {
			t.Fatalf("staged=%v attempts=%d error=%v", staged, pool.attempts, err)
		}
		failure := errors.New("database failure")
		pool.failure = failure
		if err := RecoverPending(t.Context(), pool, unusedRecoveryStore{}, time.Now(), 10); !errors.Is(err, failure) {
			t.Fatalf("staged=%v failure hidden: %v", staged, err)
		}
	}
}
