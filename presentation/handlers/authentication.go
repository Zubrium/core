package handlers

import (
	"context"
	"fmt"
	"time"

	appidentity "github.com/Zubrium/core/v2/application/identity"
	"github.com/Zubrium/core/v2/domain/access"
	"github.com/Zubrium/core/v2/infrastructure/identity"
)

// Session stores only an authentication digest and deliberately formats as redacted.
type Session struct {
	hash []byte
	mode access.SessionMode
}

func (Session) String() string                 { return "[redacted session]" }
func (Session) Format(state fmt.State, _ rune) { _, _ = state.Write([]byte("[redacted session]")) }

func (r *Runtime) authenticate(ctx context.Context, secret string) (Session, error) {
	session, _, err := r.authenticatePrincipal(ctx, secret)
	return session, err
}

// CreatedSession is the one-time result of exchanging a Core credential for
// a revocable session bound to that exact credential.
type CreatedSession struct {
	Token             string
	Principal         Principal
	IdleExpiresAt     time.Time
	AbsoluteExpiresAt time.Time
}

func (CreatedSession) String() string { return "[redacted session]" }
func (CreatedSession) Format(state fmt.State, _ rune) {
	_, _ = state.Write([]byte("[redacted session]"))
}

func (r *Runtime) createSession(ctx context.Context, credential string, mode SessionMode) (CreatedSession, error) {
	if err := r.valid(); err != nil {
		return CreatedSession{}, err
	}
	if r.sessions == nil {
		return CreatedSession{}, ErrUnavailable
	}
	created, err := r.sessions.Create(ctx, credential, mode)
	if err != nil {
		return CreatedSession{}, err
	}
	return CreatedSession{Token: created.Token, Principal: created.Session.Principal,
		IdleExpiresAt: created.Session.IdleExpiresAt, AbsoluteExpiresAt: created.Session.AbsoluteExpires}, nil
}

func (r *Runtime) authenticateSession(ctx context.Context, token string) (Session, Principal, error) {
	if err := r.valid(); err != nil {
		return Session{}, Principal{}, err
	}
	if r.sessions == nil {
		return Session{}, Principal{}, ErrUnavailable
	}
	resolved, err := r.sessions.Authenticate(ctx, token)
	if err != nil {
		return Session{}, Principal{}, err
	}
	mode, err := appidentity.TokenMode(token)
	if err != nil {
		return Session{}, Principal{}, err
	}
	return Session{hash: identity.HashSecret(token), mode: mode}, resolved.Principal, nil
}

func (r *Runtime) revokeSession(ctx context.Context, token string) error {
	if err := r.valid(); err != nil {
		return err
	}
	if r.sessions == nil {
		return ErrUnavailable
	}
	return r.sessions.Revoke(ctx, token)
}

func (r *Runtime) authenticatePrincipal(ctx context.Context, secret string) (Session, access.Principal, error) {
	if err := r.valid(); err != nil {
		return Session{}, access.Principal{}, err
	}
	if r.identities == nil {
		return Session{}, access.Principal{}, ErrUnavailable
	}
	principal, err := r.identities.Authenticate(ctx, secret)
	if err != nil {
		return Session{}, access.Principal{}, err
	}
	return Session{hash: identity.HashSecret(secret)}, principal, nil
}

func (r *Runtime) actor(ctx context.Context, session Session) (access.Principal, error) {
	if err := r.valid(); err != nil {
		return access.Principal{}, err
	}
	if r.identities == nil {
		return access.Principal{}, ErrUnavailable
	}
	if session.mode != "" {
		if r.sessions == nil {
			return access.Principal{}, ErrUnavailable
		}
		resolved, err := r.sessions.ResolveHash(ctx, session.mode, session.hash)
		if err != nil {
			return access.Principal{}, err
		}
		return resolved.Principal, nil
	}
	return r.identities.AuthenticateHash(ctx, session.hash)
}
