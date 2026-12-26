package presentation

import (
	"github.com/Zubrium/core/v2/presentation/handlers"
)

type Session = handlers.Session
type CreatedSession = handlers.CreatedSession

var ErrSessionCapacity = handlers.ErrSessionCapacity

type SessionMode = handlers.SessionMode

const SessionPersistent = handlers.SessionPersistent
const SessionEphemeral = handlers.SessionEphemeral

type SessionCapability = handlers.SessionCapability

var ErrForbidden = handlers.ErrForbidden
var ErrUnauthorized = handlers.ErrUnauthorized
var ErrManagerInvariant = handlers.ErrManagerInvariant

type Principal = handlers.Principal
type Credential = handlers.Credential
type Group = handlers.Group

type IdentityAdminCapability = handlers.IdentityAdminCapability

type IdentityCapability = handlers.IdentityCapability
type FilesCapability = handlers.FilesCapability
