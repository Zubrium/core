package bootstrap

import (
	"context"
	"errors"

	appidentity "github.com/Zubrium/core/v3/application/identity"
	"github.com/Zubrium/core/v3/infrastructure/db"
	mariaadapter "github.com/Zubrium/core/v3/infrastructure/db/adapters/mariadb"
	pgadapter "github.com/Zubrium/core/v3/infrastructure/db/adapters/postgres"
	sqliteadapter "github.com/Zubrium/core/v3/infrastructure/db/adapters/sqlite"
	"github.com/Zubrium/core/v3/infrastructure/db/repositories"
	"github.com/Zubrium/core/v3/presentation/lib/config"
)

// RecoverBootstrap is an operator-only recovery utility. It assumes the fresh
// database schema is already installed and never runs DDL itself.
func RecoverBootstrap(ctx context.Context, cfg config.DatabaseConfig) (string, error) {
	var database db.Pool
	var closeDatabase func() error
	switch cfg.Type {
	case config.DatabaseTypePostgres:
		pool, err := pgadapter.OpenPostgreSQL(ctx, postgresPoolConfig(cfg))
		if err != nil {
			return "", err
		}
		database, closeDatabase = pgadapter.WrapPostgreSQL(pool), func() error { pool.Close(); return nil }
	case config.DatabaseTypeSQLite:
		db, err := sqliteadapter.OpenExistingSQLite(ctx, sqliteadapter.SQLiteConfig{
			Path: cfg.SQLitePath, MaxConnections: int(cfg.MaxConnections), BusyTimeout: cfg.SQLiteBusyTimeout,
		})
		if err != nil {
			return "", err
		}
		database, closeDatabase = db.RelationalPool(), db.Close
	case config.DatabaseTypeMariaDB:
		maria, err := mariaadapter.OpenMariaDB(ctx, mariaPoolConfig(cfg))
		if err != nil {
			return "", err
		}
		if err := mariaadapter.ValidateMariaRuntimeAccess(ctx, maria); err != nil {
			_ = maria.Close()
			return "", err
		}
		database, closeDatabase = maria, maria.Close
	default:
		return "", errors.New("core database type must be postgres, sqlite or mariadb")
	}
	defer closeDatabase()
	identities, err := appidentity.NewService(repositories.IdentityRepository{Pool: database})
	if err != nil {
		return "", err
	}
	return identities.RecoverBootstrapCredential(ctx)
}
