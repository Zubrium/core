//go:build core_test_sources

package repositories

import (
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"syscall"
	"testing"

	"github.com/Zubrium/core/v3/domain/coordination"
)

func TestCoordinatorDisconnectIsNotBusy(t *testing.T) {
	for _, cause := range []error{driver.ErrBadConn, io.EOF, io.ErrUnexpectedEOF, syscall.ECONNRESET, syscall.ECONNREFUSED, syscall.EPIPE} {
		err := coordinatorStoreError(fmt.Errorf("wrapped: %w", cause))
		if !errors.Is(err, coordination.ErrStoreDisconnected) || !errors.Is(err, cause) || errors.Is(err, coordination.ErrStoreBusy) {
			t.Fatal(err)
		}
	}
	for _, err := range []error{errors.New("EOF"), errors.Join(coordination.ErrLeaseLost, io.EOF), errors.Join(coordination.ErrTaskNotOwned, io.EOF)} {
		if coordinatorStoreError(err) != err {
			t.Fatal(err)
		}
	}
}
