package transfer

import (
	"context"
	"errors"
	"net/url"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	// InitializeOfflineDestination applies the Core Atlas baseline to a new,
	// isolated destination without bootstrapping application data.
	mariaadapter "github.com/Zubrium/core/v2/infrastructure/db/adapters/mariadb"
	pgadapter "github.com/Zubrium/core/v2/infrastructure/db/adapters/postgres"
	sqliteadapter "github.com/Zubrium/core/v2/infrastructure/db/adapters/sqlite"
)

func InitializeOfflineDestination(ctx context.Context, endpoint OfflineEndpoint, atlas string, timeout, sqliteBusy time.Duration, confirmed bool) error {
	if ctx == nil || !confirmed || timeout <= 0 {
		return errors.New("explicit offline confirmation and positive timeout required")
	}
	switch endpoint.Type {
	case "sqlite":
		if endpoint.URL != "" || sqliteBusy < time.Millisecond || atlas != "" {
			return errors.New("invalid SQLite initialization configuration")
		}
		path, err := sqliteadapter.CanonicalNewDatabasePath(endpoint.Path)
		if err != nil {
			return err
		}
		file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
		if err != nil {
			return errors.New("SQLite destination must be a new file")
		}
		if err := file.Close(); err != nil {
			return errors.New("close new SQLite destination failed")
		}
		database, err := sqliteadapter.OpenSQLite(ctx, sqliteadapter.SQLiteConfig{Path: path, MaxConnections: 1, BusyTimeout: sqliteBusy})
		if err != nil {
			return errors.New("initialize SQLite destination failed; inspect the new file before retrying")
		}
		return database.Close()
	case "postgres":
		u, err := url.Parse(endpoint.URL)
		if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") || u.Host == "" || u.User == nil || endpoint.Path != "" || atlas == "" || sqliteBusy != 0 {
			return errors.New("invalid PostgreSQL initialization configuration")
		}
		pool, err := pgxpool.New(ctx, endpoint.URL)
		if err != nil {
			return errors.New("connect to PostgreSQL destination failed")
		}
		defer pool.Close()
		var objects, users int
		err = pool.QueryRow(ctx, `SELECT
			(SELECT count(*) FROM pg_namespace WHERE nspname NOT IN ('pg_catalog','information_schema','public') AND nspname NOT LIKE 'pg_%') +
			(SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='public') +
			(SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE n.nspname='public'),
			(SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND pid<>pg_backend_pid())`).Scan(&objects, &users)
		if err != nil || objects != 0 || users != 0 {
			return errors.New("PostgreSQL destination must be empty and unused")
		}
		if err := pgadapter.Migrate(ctx, pool, atlas, timeout); err != nil {
			return errors.New("initialize PostgreSQL destination failed; inspect the destination before retrying")
		}
		return nil
	case "mariadb":
		if endpoint.Path != "" || atlas == "" || sqliteBusy != 0 {
			return errors.New("invalid MariaDB initialization configuration")
		}
		database, err := mariaadapter.OpenMariaDB(ctx, mariaadapter.MariaDBConfig{URL: endpoint.URL, MaxConnections: 2, ConnectTimeout: timeout, MaxLifetime: timeout, MaxIdleTime: timeout})
		if err != nil {
			return errors.New("connect to MariaDB destination failed")
		}
		defer database.Close()
		if err := database.CheckEmptyDestination(ctx); err != nil {
			return err
		}
		if err := mariaadapter.MigrateMariaDB(ctx, database, endpoint.URL, atlas, timeout); err != nil {
			return errors.New("initialize MariaDB destination failed; inspect the destination before retrying")
		}
		return nil
	default:
		return errors.New("unknown database type")
	}
}
