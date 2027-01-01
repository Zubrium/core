// Package presentation is the public entry point for Core runtime capabilities.
package lib

import (
	"context"

	"github.com/Zubrium/core/v3/presentation/lib/bootstrap"
	"github.com/Zubrium/core/v3/presentation/lib/config"
	"github.com/Zubrium/core/v3/presentation/lib/handlers"
)

// Start verifies the private storage boundary, initializes a fresh Atlas schema
// if necessary, and creates the bootstrap account only after migration succeeds.
func Start(ctx context.Context, cfg RuntimeConfig) (*Runtime, string, error) {
	return bootstrap.Start(ctx, cfg, handlers.StartPrepared)
}

// RecoverBootstrap is an operator-only recovery utility. It assumes the fresh
// database schema is already installed and never runs DDL itself.
func RecoverBootstrap(ctx context.Context, cfg config.DatabaseConfig) (string, error) {
	return bootstrap.RecoverBootstrap(ctx, cfg)
}

// ValidateDatabaseURLs keeps runtime DML and Atlas schema privileges on
// separate PostgreSQL identities while ensuring both credentials target the
// same database name.
func ValidateDatabaseURLs(runtimeURL, migrationURL string) error {
	return config.ValidateDatabaseURLs(runtimeURL, migrationURL)
}

// ValidateMariaDBURLs verifies that runtime and migration identities share one
// explicit endpoint and database while using distinct credentials.
func ValidateMariaDBURLs(runtimeURL, migrationURL string) error {
	return config.ValidateMariaDBURLs(runtimeURL, migrationURL)
}

var ErrDuplicate = handlers.ErrDuplicate
var ErrUnavailable = handlers.ErrUnavailable
var ErrInvalid = handlers.ErrInvalid

type Registry = handlers.Registry

func NewRegistry() *Registry { return handlers.NewRegistry() }

type Runtime = handlers.Runtime

type DataRegistrationCapability = handlers.DataRegistrationCapability
type CoordinatorCapability = handlers.CoordinatorCapability

type ShardingCapability = handlers.ShardingCapability
type MigrationRequest = handlers.MigrationRequest

// ShardAuditCursor addresses a bounded operator audit page.
type ShardAuditCursor = handlers.ShardAuditCursor

// MigrationID returns the stable lookup key for a manual partition transfer.
func MigrationID(r MigrationRequest) string { return handlers.MigrationID(r) }
