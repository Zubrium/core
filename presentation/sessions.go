package presentation

import (
	"context"
	"github.com/Zubrium/core/v2/domain/access"
)

var ErrSessionCapacity = access.ErrSessionCapacity

type SessionMode = access.SessionMode

const (
	SessionPersistent = access.SessionPersistent
	SessionEphemeral  = access.SessionEphemeral
)

// SessionCapability exchanges a valid credential for a revocable Core session
// bound to that credential. Presentation decides how a client transports it.
type SessionCapability interface {
	CreateSession(context.Context, string, SessionMode) (CreatedSession, error)
	AuthenticateSession(context.Context, string) (Session, Principal, error)
	RevokeSession(context.Context, string) error
}

type sessionCapability struct{ runtime *Runtime }

func (r *Runtime) Sessions() SessionCapability { return sessionCapability{r} }
func (c sessionCapability) CreateSession(ctx context.Context, credential string, mode SessionMode) (CreatedSession, error) {
	return c.runtime.createSession(ctx, credential, mode)
}
func (c sessionCapability) AuthenticateSession(ctx context.Context, token string) (Session, Principal, error) {
	return c.runtime.authenticateSession(ctx, token)
}
func (c sessionCapability) RevokeSession(ctx context.Context, token string) error {
	return c.runtime.revokeSession(ctx, token)
}
