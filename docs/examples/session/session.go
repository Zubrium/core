// Package session demonstrates authenticating through the Core session capability.
package session

import (
	"context"

	"github.com/Zubrium/core/v2/presentation"
)

// Authenticate resolves a session token using the host's scoped capability.
// The caller must handle the error and must never log the token.
func Authenticate(ctx context.Context, sessions presentation.SessionCapability, token string) (presentation.Session, presentation.Principal, error) {
	return sessions.AuthenticateSession(ctx, token)
}
