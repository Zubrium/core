package presentation

import (
	"context"
	"time"

	"github.com/Zubrium/core/v2/domain/access"
)

// IdentityAdminCapability contains only account, credential, and direct group
// assignment operations. It is a privilege interface, not a user kind.
type IdentityAdminCapability interface {
	Authenticate(context.Context, string) (Session, error)
	CreatePrincipal(context.Context, Session, string, *time.Time) (string, string, error)
	CreatePrincipalWithAccess(context.Context, Session, string, *time.Time, bool, map[string]access.Level) (string, string, error)
	ListPrincipals(context.Context, Session) ([]Principal, error)
	SetPrincipalManagement(context.Context, Session, string, bool) error
	DeactivatePrincipal(context.Context, Session, string) error
	IssueCredential(context.Context, Session, string, *time.Time) (string, string, error)
	ListCredentials(context.Context, Session, string) ([]Credential, error)
	RevokeCredential(context.Context, Session, string) error
	SetGroupAccess(context.Context, Session, string, string, access.Level) error
	GroupAccess(context.Context, Session, string, string) (access.Level, error)
	ListAccessGroups(context.Context, Session) ([]Group, error)
}

type identityAdminCapability struct{ runtime *Runtime }

func (r *Runtime) IdentityAdmin() IdentityAdminCapability {
	return &identityAdminCapability{runtime: r}
}

func (c *identityAdminCapability) runtimeOrError() (*Runtime, error) {
	if c == nil || c.runtime == nil {
		return nil, ErrUnavailable
	}
	if err := c.runtime.valid(); err != nil {
		return nil, err
	}
	return c.runtime, nil
}

func (c *identityAdminCapability) Authenticate(ctx context.Context, credential string) (Session, error) {
	r, err := c.runtimeOrError()
	if err != nil {
		return Session{}, err
	}
	return r.authenticate(ctx, credential)
}

func (c *identityAdminCapability) CreatePrincipal(ctx context.Context, session Session, name string, expires *time.Time) (string, string, error) {
	r, err := c.runtimeOrError()
	if err != nil {
		return "", "", err
	}
	return r.createPrincipal(ctx, session, name, expires)
}

func (c *identityAdminCapability) CreatePrincipalWithAccess(ctx context.Context, session Session, name string, expires *time.Time, canManageAdministrators bool, groups map[string]access.Level) (string, string, error) {
	r, err := c.runtimeOrError()
	if err != nil {
		return "", "", err
	}
	return r.createPrincipalWithAccess(ctx, session, name, expires, canManageAdministrators, groups)
}

func (c *identityAdminCapability) ListPrincipals(ctx context.Context, session Session) ([]Principal, error) {
	r, err := c.runtimeOrError()
	if err != nil {
		return nil, err
	}
	return r.listPrincipals(ctx, session)
}

func (c *identityAdminCapability) SetPrincipalManagement(ctx context.Context, session Session, principalID string, enabled bool) error {
	r, err := c.runtimeOrError()
	if err != nil {
		return err
	}
	return r.setPrincipalManagement(ctx, session, principalID, enabled)
}

func (c *identityAdminCapability) DeactivatePrincipal(ctx context.Context, session Session, principalID string) error {
	r, err := c.runtimeOrError()
	if err != nil {
		return err
	}
	return r.deactivatePrincipal(ctx, session, principalID)
}

func (c *identityAdminCapability) IssueCredential(ctx context.Context, session Session, principalID string, expires *time.Time) (string, string, error) {
	r, err := c.runtimeOrError()
	if err != nil {
		return "", "", err
	}
	return r.issueCredential(ctx, session, principalID, expires)
}

func (c *identityAdminCapability) ListCredentials(ctx context.Context, session Session, principalID string) ([]Credential, error) {
	r, err := c.runtimeOrError()
	if err != nil {
		return nil, err
	}
	return r.listCredentials(ctx, session, principalID)
}

func (c *identityAdminCapability) RevokeCredential(ctx context.Context, session Session, credentialID string) error {
	r, err := c.runtimeOrError()
	if err != nil {
		return err
	}
	return r.revokeCredential(ctx, session, credentialID)
}

func (c *identityAdminCapability) SetGroupAccess(ctx context.Context, session Session, principalID, group string, level access.Level) error {
	r, err := c.runtimeOrError()
	if err != nil {
		return err
	}
	return r.setGroupAccess(ctx, session, principalID, group, level)
}

func (c *identityAdminCapability) GroupAccess(ctx context.Context, session Session, principalID, group string) (access.Level, error) {
	r, err := c.runtimeOrError()
	if err != nil {
		return access.LevelNone, err
	}
	return r.groupAccess(ctx, session, principalID, group)
}

func (c *identityAdminCapability) ListAccessGroups(ctx context.Context, session Session) ([]Group, error) {
	r, err := c.runtimeOrError()
	if err != nil {
		return nil, err
	}
	return r.listAccessGroups(ctx, session)
}

var _ IdentityAdminCapability = (*identityAdminCapability)(nil)
