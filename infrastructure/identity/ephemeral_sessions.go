package identity

import (
	"github.com/Zubrium/core/v2/domain/access"
	"sync"
	"time"
)

// EphemeralSessions is a bounded process-local store. The lock protects both
// expiry checks and mutations, including revocation and shutdown.
type EphemeralSessions struct {
	mu       sync.Mutex
	capacity int
	closed   bool
	entries  map[[32]byte]access.EphemeralSession
}

func NewEphemeralSessions(capacity int) (*EphemeralSessions, error) {
	if capacity <= 0 {
		return nil, access.ErrInvalid
	}
	return &EphemeralSessions{capacity: capacity, entries: make(map[[32]byte]access.EphemeralSession)}, nil
}

func (s *EphemeralSessions) prune(now time.Time) {
	for key, entry := range s.entries {
		if !entry.IdleExpiresAt.After(now) || !entry.AbsoluteExpires.After(now) {
			delete(s.entries, key)
		}
	}
}

func (s *EphemeralSessions) Insert(key [32]byte, entry access.EphemeralSession, now time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return access.ErrUnauthorized
	}
	s.prune(now)
	if _, exists := s.entries[key]; exists {
		return access.ErrInvalid
	}
	if len(s.entries) >= s.capacity {
		return access.ErrSessionCapacity
	}
	s.entries[key] = entry
	return nil
}

func (s *EphemeralSessions) current(key [32]byte, now time.Time) (access.EphemeralSession, error) {
	entry, ok := s.entries[key]
	if s.closed || !ok || !entry.IdleExpiresAt.After(now) || !entry.AbsoluteExpires.After(now) {
		delete(s.entries, key)
		return access.EphemeralSession{}, access.ErrUnauthorized
	}
	return entry, nil
}

func (s *EphemeralSessions) Get(key [32]byte, now time.Time) (access.EphemeralSession, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.current(key, now)
}

func (s *EphemeralSessions) Renew(key [32]byte, now time.Time, ttl time.Duration) (access.EphemeralSession, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, err := s.current(key, now)
	if err != nil {
		return access.EphemeralSession{}, err
	}
	if ttl <= 0 {
		return access.EphemeralSession{}, access.ErrInvalid
	}
	if now.After(entry.LastSeenAt) {
		entry.LastSeenAt = now
		entry.IdleExpiresAt = now.Add(ttl)
		if entry.IdleExpiresAt.After(entry.AbsoluteExpires) {
			entry.IdleExpiresAt = entry.AbsoluteExpires
		}
		s.entries[key] = entry
	}
	return entry, nil
}

func (s *EphemeralSessions) Revoke(key [32]byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.entries, key)
}
func (s *EphemeralSessions) Prune(now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.prune(now)
}
func (s *EphemeralSessions) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	s.entries = nil
}
