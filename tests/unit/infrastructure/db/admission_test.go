//go:build core_test_sources

package db

import (
	"errors"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/application/resource"
	"github.com/Zubrium/core/v3/domain/files"
)

func TestSQLAdmissionPreservesOverloadCause(t *testing.T) {
	lane := resource.Lane{MaxConcurrent: 3, Reserved: 1, Queue: 0, Wait: time.Second}
	manager, err := resource.NewSerial(resource.Config{Total: 3, Critical: lane, Interactive: lane, Background: resource.Lane{MaxConcurrent: 1, Reserved: 1, Wait: time.Second}})
	if err != nil {
		t.Fatal(err)
	}
	defer manager.Close()
	release, err := manager.Acquire(t.Context(), resource.Interactive)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	_, err = (LimitedPool{Manager: manager}).acquire(t.Context())
	for _, cause := range []error{ErrOverloaded, files.ErrUnavailable, resource.ErrOverloaded, resource.ErrQueueFull} {
		if !errors.Is(err, cause) {
			t.Fatalf("%v does not preserve %v", err, cause)
		}
	}
}
