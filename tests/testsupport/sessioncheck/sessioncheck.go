// Package sessioncheck exercises the same session contract against SQL backends.
package sessioncheck

import (
	"context"
	"errors"
	"testing"
	"time"

	app "github.com/Zubrium/core/v3/application/identity"
	"github.com/Zubrium/core/v3/domain/access"
	memory "github.com/Zubrium/core/v3/infrastructure/identity"
)

type Repository interface {
	access.SessionRepository
	access.IdentityRepository
}

func Run(t *testing.T, countSessions func(context.Context) (int, error), expireCredential func(context.Context, string) error, repo Repository, checkBudget func([]byte, time.Time)) {
	t.Helper()
	ctx := context.Background()
	secret, created, err := repo.Bootstrap(ctx, "", map[string]access.Level{"test": access.LevelWrite})
	if err != nil || !created {
		t.Fatalf("bootstrap: %v", err)
	}
	principal, err := repo.Authenticate(ctx, secret)
	if err != nil {
		t.Fatal(err)
	}
	userID, credential, err := repo.CreatePrincipalWithAccess(ctx, principal, "Session user", nil, false, map[string]access.Level{"test": access.LevelRead})
	if err != nil {
		t.Fatal(err)
	}
	creds, err := repo.ListCredentials(ctx, principal, func() string {
		p, e := repo.Authenticate(ctx, credential)
		if e != nil {
			t.Fatal(e)
		}
		return p.ID
	}())
	if err != nil || len(creds) != 1 {
		t.Fatalf("credentials: %v", err)
	}
	newService := func() *app.SessionService {
		store, e := memory.NewEphemeralSessions(1)
		if e != nil {
			t.Fatal(e)
		}
		s, e := app.NewSessionService(repo, store, time.Hour, 2*time.Hour, time.Minute)
		if e != nil {
			t.Fatal(e)
		}
		t.Cleanup(s.Close)
		return s
	}
	service := newService()
	if _, err := service.Create(ctx, credential, ""); err == nil {
		t.Fatal("missing mode accepted")
	}
	if _, err := service.Create(ctx, credential, "other"); err == nil {
		t.Fatal("unknown mode accepted")
	}
	var persistent, ephemeral app.IssuedSession
	for _, mode := range []access.SessionMode{access.SessionPersistent, access.SessionEphemeral} {
		issued, e := service.Create(ctx, credential, mode)
		if e != nil {
			t.Fatalf("%s create: %v", mode, e)
		}
		resolved, e := service.Authenticate(ctx, issued.Token)
		if e != nil || resolved.CredentialID != creds[0].ID || resolved.Principal.ID != issued.Session.Principal.ID {
			t.Fatalf("%s authenticate: %v", mode, e)
		}
		if mode == access.SessionPersistent {
			persistent = issued
		} else {
			ephemeral = issued
		}
	}
	rows, err := countSessions(ctx)
	if err != nil || rows != 1 {
		t.Fatalf("session rows=%d err=%v", rows, err)
	}
	if _, err := service.Create(ctx, credential, access.SessionEphemeral); !errors.Is(err, access.ErrSessionCapacity) {
		t.Fatalf("capacity: %v", err)
	}
	for _, token := range []string{"ss_bad", "es_bad", "other", "ss_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"} {
		if _, err := service.Authenticate(ctx, token); !errors.Is(err, access.ErrUnauthorized) {
			t.Fatalf("invalid token accepted: %v", err)
		}
	}
	restarted := newService()
	if _, err := restarted.Authenticate(ctx, ephemeral.Token); !errors.Is(err, access.ErrUnauthorized) {
		t.Fatalf("foreign process accepted: %v", err)
	}
	if _, err := restarted.Authenticate(ctx, persistent.Token); err != nil {
		t.Fatalf("persistent restart: %v", err)
	}
	if err := service.Revoke(ctx, ephemeral.Token); err != nil {
		t.Fatal(err)
	}
	if _, err := service.Authenticate(ctx, ephemeral.Token); !errors.Is(err, access.ErrUnauthorized) {
		t.Fatalf("revoked ephemeral: %v", err)
	}
	ephemeral, err = service.Create(ctx, credential, access.SessionEphemeral)
	if err != nil {
		t.Fatal(err)
	}
	checkBudget(memory.HashSecret(persistent.Token), persistent.Session.LastSeenAt)

	// Expiry is exclusive at the exact absolute deadline.
	now := persistent.Session.AbsoluteExpires
	if _, err := repo.AuthenticateSession(ctx, memory.HashSecret(persistent.Token), now, time.Hour, time.Minute); !errors.Is(err, access.ErrUnauthorized) {
		t.Fatalf("absolute boundary accepted: %v", err)
	}

	if err := repo.RevokeCredential(ctx, principal, creds[0].ID); err != nil {
		t.Fatal(err)
	}
	for _, token := range []string{persistent.Token, ephemeral.Token} {
		if _, err := service.Authenticate(ctx, token); !errors.Is(err, access.ErrUnauthorized) {
			t.Fatalf("revoked credential accepted: %v", err)
		}
	}

	if err := service.Revoke(ctx, ephemeral.Token); err != nil {
		t.Fatal(err)
	}

	_, second, err := repo.IssueCredential(ctx, principal, userID, nil)
	if err != nil {
		t.Fatal(err)
	}
	secondCred, err := repo.SessionCredentialByHash(ctx, memory.HashSecret(second), time.Now())
	if err != nil {
		t.Fatal(err)
	}
	var tokens []string
	for _, mode := range []access.SessionMode{access.SessionPersistent, access.SessionEphemeral} {
		issued, err := service.Create(ctx, second, mode)
		if err != nil {
			t.Fatal(err)
		}
		tokens = append(tokens, issued.Token)
	}
	if err := expireCredential(ctx, secondCred.ID); err != nil {
		t.Fatal(err)
	}
	for _, token := range tokens {
		if _, err := service.Authenticate(ctx, token); !errors.Is(err, access.ErrUnauthorized) {
			t.Fatalf("expired credential accepted: %v", err)
		}
	}
	if err := service.Revoke(ctx, tokens[1]); err != nil {
		t.Fatal(err)
	}
	_, third, err := repo.IssueCredential(ctx, principal, userID, nil)
	if err != nil {
		t.Fatal(err)
	}
	tokens = nil
	for _, mode := range []access.SessionMode{access.SessionPersistent, access.SessionEphemeral} {
		issued, err := service.Create(ctx, third, mode)
		if err != nil {
			t.Fatal(err)
		}
		tokens = append(tokens, issued.Token)
	}
	if err := repo.DeactivatePrincipal(ctx, principal, userID); err != nil {
		t.Fatal(err)
	}
	for _, token := range tokens {
		if _, err := service.Authenticate(ctx, token); !errors.Is(err, access.ErrUnauthorized) {
			t.Fatalf("inactive principal accepted: %v", err)
		}
	}
}
