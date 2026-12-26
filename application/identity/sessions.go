package identity

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/Zubrium/core/v2/domain/access"
	"github.com/google/uuid"
)

var ErrSessionInvalid = errors.New("invalid Core session")

const maxSessionLifetime = 365 * 24 * time.Hour

type SessionService struct {
	repository                          access.SessionRepository
	ephemeral                           access.EphemeralSessions
	idleTTL, absoluteTTL, renewInterval time.Duration
	now                                 func() time.Time
}

type IssuedSession struct {
	Token   string
	Session access.CredentialSession
}

func (IssuedSession) String() string { return "[redacted session]" }
func (IssuedSession) Format(state fmt.State, _ rune) {
	_, _ = state.Write([]byte("[redacted session]"))
}

func NewSessionService(repository access.SessionRepository, ephemeral access.EphemeralSessions, idleTTL, absoluteTTL, renewInterval time.Duration) (*SessionService, error) {
	if repository == nil || ephemeral == nil || idleTTL <= 0 || renewInterval <= 0 || renewInterval >= idleTTL || absoluteTTL < idleTTL || absoluteTTL > maxSessionLifetime {
		return nil, ErrSessionInvalid
	}
	return &SessionService{repository: repository, ephemeral: ephemeral, idleTTL: idleTTL, absoluteTTL: absoluteTTL, renewInterval: renewInterval, now: time.Now}, nil
}

func (s *SessionService) Create(ctx context.Context, credential string, mode access.SessionMode) (IssuedSession, error) {
	if s == nil || s.repository == nil || s.ephemeral == nil || ctx == nil || len(credential) < 32 || len(credential) > 512 {
		return IssuedSession{}, access.ErrUnauthorized
	}
	if err := ctx.Err(); err != nil {
		return IssuedSession{}, err
	}
	var prefix string
	switch mode {
	case access.SessionPersistent:
		prefix = "ss_"
	case access.SessionEphemeral:
		prefix = "es_"
	default:
		return IssuedSession{}, ErrSessionInvalid
	}
	token, err := newOpaqueToken(prefix)
	if err != nil {
		return IssuedSession{}, err
	}
	now := s.now().UTC()
	idle, absolute := now.Add(s.idleTTL), now.Add(s.absoluteTTL)
	var session access.CredentialSession
	if mode == access.SessionPersistent {
		session, err = s.repository.CreateSession(ctx, digest(credential), digest(token), now, idle, absolute)
	} else {
		var resolved access.SessionCredential
		resolved, err = s.repository.SessionCredentialByHash(ctx, digest(credential), now)
		if err != nil {
			return IssuedSession{}, err
		}
		if !validCredential(resolved) {
			return IssuedSession{}, access.ErrUnauthorized
		}
		var id uuid.UUID
		id, err = uuid.NewRandom()
		if err != nil {
			return IssuedSession{}, err
		}
		entry := access.EphemeralSession{ID: id.String(), CredentialID: resolved.ID, CreatedAt: now, LastSeenAt: now, IdleExpiresAt: idle, AbsoluteExpires: absolute}
		if err := ctx.Err(); err != nil {
			return IssuedSession{}, err
		}
		err = s.ephemeral.Insert(sha256.Sum256([]byte(token)), entry, now)
		session = withPrincipal(entry, resolved.Principal)
	}
	if err != nil {
		return IssuedSession{}, err
	}
	if session.ID == "" || session.CredentialID == "" || session.Principal.ID == "" || !session.Principal.Active || !session.IdleExpiresAt.After(now) || !session.AbsoluteExpires.After(now) {
		return IssuedSession{}, access.ErrUnauthorized
	}
	return IssuedSession{Token: token, Session: session}, nil
}

// TokenMode validates the complete token before selecting exactly one store.
func TokenMode(token string) (access.SessionMode, error) {
	for _, item := range []struct {
		prefix string
		mode   access.SessionMode
	}{{"ss_", access.SessionPersistent}, {"es_", access.SessionEphemeral}} {
		if validOpaqueToken(token, item.prefix) {
			return item.mode, nil
		}
	}
	return "", access.ErrUnauthorized
}

func (s *SessionService) Authenticate(ctx context.Context, token string) (access.CredentialSession, error) {
	mode, err := TokenMode(token)
	if err != nil {
		return access.CredentialSession{}, err
	}
	return s.ResolveHash(ctx, mode, digest(token))
}

func (s *SessionService) ResolveHash(ctx context.Context, mode access.SessionMode, hash []byte) (access.CredentialSession, error) {
	if s == nil || s.repository == nil || s.ephemeral == nil || ctx == nil || len(hash) != sha256.Size {
		return access.CredentialSession{}, access.ErrUnauthorized
	}
	if err := ctx.Err(); err != nil {
		return access.CredentialSession{}, err
	}
	now := s.now().UTC()
	var session access.CredentialSession
	switch mode {
	case access.SessionPersistent:
		var err error
		session, err = s.repository.AuthenticateSession(ctx, hash, now, s.idleTTL, s.renewInterval)
		if err != nil {
			return access.CredentialSession{}, err
		}
	case access.SessionEphemeral:
		key := [32]byte(hash)
		entry, err := s.ephemeral.Get(key, now)
		if err != nil {
			return access.CredentialSession{}, err
		}
		credential, err := s.repository.SessionCredentialByID(ctx, entry.CredentialID, now)
		if err != nil {
			return access.CredentialSession{}, err
		}
		if !validCredential(credential) || credential.ID != entry.CredentialID {
			return access.CredentialSession{}, access.ErrUnauthorized
		}
		// Recheck expiry using the current time after the authoritative read.
		entry, err = s.ephemeral.Renew(key, s.now().UTC(), s.idleTTL)
		if err != nil {
			return access.CredentialSession{}, err
		}
		if entry.CredentialID != credential.ID {
			return access.CredentialSession{}, access.ErrUnauthorized
		}
		session = withPrincipal(entry, credential.Principal)
	default:
		return access.CredentialSession{}, access.ErrUnauthorized
	}
	if session.ID == "" || session.CredentialID == "" || session.Principal.ID == "" || !session.Principal.Active {
		return access.CredentialSession{}, access.ErrUnauthorized
	}
	return session, nil
}

func validCredential(c access.SessionCredential) bool {
	return c.ID != "" && c.Principal.ID != "" && c.Principal.Active
}
func withPrincipal(e access.EphemeralSession, p access.Principal) access.CredentialSession {
	return access.CredentialSession{ID: e.ID, CredentialID: e.CredentialID, Principal: p, CreatedAt: e.CreatedAt, LastSeenAt: e.LastSeenAt, IdleExpiresAt: e.IdleExpiresAt, AbsoluteExpires: e.AbsoluteExpires}
}

func (s *SessionService) Revoke(ctx context.Context, token string) error {
	if s == nil || s.repository == nil || s.ephemeral == nil || ctx == nil {
		return access.ErrUnauthorized
	}
	mode, err := TokenMode(token)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	hash := digest(token)
	switch mode {
	case access.SessionPersistent:
		return s.repository.RevokeSession(ctx, hash, s.now().UTC())
	case access.SessionEphemeral:
		s.ephemeral.Revoke([32]byte(hash))
		return nil
	}
	return access.ErrUnauthorized
}
func (s *SessionService) Prune(now time.Time) {
	if s != nil {
		s.ephemeral.Prune(now)
	}
}
func (s *SessionService) Close() {
	if s != nil {
		s.ephemeral.Close()
	}
}

func newOpaqueToken(prefix string) (string, error) {
	var random [32]byte
	if _, err := rand.Read(random[:]); err != nil {
		return "", err
	}
	return prefix + base64.RawURLEncoding.EncodeToString(random[:]), nil
}
func validOpaqueToken(value, prefix string) bool {
	if len(value) != len(prefix)+43 || !strings.HasPrefix(value, prefix) {
		return false
	}
	decoded, err := base64.RawURLEncoding.Strict().DecodeString(value[len(prefix):])
	return err == nil && len(decoded) == 32
}
func digest(value string) []byte { hash := sha256.Sum256([]byte(value)); return hash[:] }
