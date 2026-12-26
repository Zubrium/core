package access

import (
	"context"
	"errors"
	"time"
)

type SessionMode string

const (
	SessionPersistent SessionMode = "persistent"
	SessionEphemeral  SessionMode = "ephemeral"
)

var ErrSessionCapacity = errors.New("Core ephemeral session capacity exhausted")

type CredentialSession struct {
	ID              string
	CredentialID    string
	Principal       Principal
	CreatedAt       time.Time
	LastSeenAt      time.Time
	IdleExpiresAt   time.Time
	AbsoluteExpires time.Time
}

type SessionCredential struct {
	ID        string
	Principal Principal
}

// SessionRepository owns persistent sessions and authoritative credential lookups.
type SessionRepository interface {
	CreateSession(context.Context, []byte, []byte, time.Time, time.Time, time.Time) (CredentialSession, error)
	AuthenticateSession(context.Context, []byte, time.Time, time.Duration, time.Duration) (CredentialSession, error)
	RevokeSession(context.Context, []byte, time.Time) error
	SessionCredentialByHash(context.Context, []byte, time.Time) (SessionCredential, error)
	SessionCredentialByID(context.Context, string, time.Time) (SessionCredential, error)
}

// EphemeralSession contains no credential secret or raw token.
type EphemeralSession struct {
	ID, CredentialID                                      string
	CreatedAt, LastSeenAt, IdleExpiresAt, AbsoluteExpires time.Time
}

// Renew must never insert an entry after revocation or cleanup.
type EphemeralSessions interface {
	Insert([32]byte, EphemeralSession, time.Time) error
	Get([32]byte, time.Time) (EphemeralSession, error)
	Renew([32]byte, time.Time, time.Duration) (EphemeralSession, error)
	Revoke([32]byte)
	Prune(time.Time)
	Close()
}
