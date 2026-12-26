//go:build core_test_sources

package identity

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/Zubrium/core/v2/domain/access"
)

func TestEphemeralSessionCapacityExpiryAndRevocation(t *testing.T) {
	if _, err := NewEphemeralSessions(0); err == nil {
		t.Fatal("zero capacity accepted")
	}
	s, err := NewEphemeralSessions(1)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	entry := access.EphemeralSession{ID: "one", CredentialID: "credential", CreatedAt: now, LastSeenAt: now, IdleExpiresAt: now.Add(time.Hour), AbsoluteExpires: now.Add(2 * time.Hour)}
	first, second := [32]byte{1}, [32]byte{2}
	if err = s.Insert(first, entry, now); err != nil {
		t.Fatal(err)
	}
	if err = s.Insert(second, entry, now); !errors.Is(err, access.ErrSessionCapacity) {
		t.Fatalf("capacity=%v", err)
	}
	renewed, err := s.Renew(first, now.Add(59*time.Minute), time.Hour)
	if err != nil || !renewed.IdleExpiresAt.Equal(now.Add(119*time.Minute)) {
		t.Fatalf("renew: %v", err)
	}
	renewed, err = s.Renew(first, now.Add(118*time.Minute), time.Hour)
	if err != nil || !renewed.IdleExpiresAt.Equal(entry.AbsoluteExpires) {
		t.Fatalf("absolute clamp: %v", err)
	}
	if _, err = s.Renew(first, entry.AbsoluteExpires, time.Hour); !errors.Is(err, access.ErrUnauthorized) {
		t.Fatalf("boundary=%v", err)
	}
	entry.CreatedAt = entry.AbsoluteExpires
	entry.LastSeenAt = entry.CreatedAt
	entry.IdleExpiresAt = entry.CreatedAt.Add(time.Hour)
	entry.AbsoluteExpires = entry.CreatedAt.Add(2 * time.Hour)
	if err = s.Insert(second, entry, entry.CreatedAt); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for j := 0; j < 100; j++ {
				_, _ = s.Renew(second, entry.CreatedAt.Add(time.Second), time.Hour)
				s.Prune(entry.CreatedAt)
			}
		}()
	}
	close(start)
	s.Revoke(second)
	wg.Wait()
	if _, err = s.Renew(second, entry.CreatedAt.Add(time.Second), time.Hour); !errors.Is(err, access.ErrUnauthorized) {
		t.Fatalf("revived: %v", err)
	}
	s.Close()
	if err = s.Insert(first, entry, entry.CreatedAt); !errors.Is(err, access.ErrUnauthorized) {
		t.Fatalf("closed store: %v", err)
	}
}
