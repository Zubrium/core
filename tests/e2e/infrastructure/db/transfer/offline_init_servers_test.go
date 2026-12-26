//go:build core_test_sources

package transfer

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	mariaadapter "github.com/Zubrium/core/v2/infrastructure/db/adapters/mariadb"
	pgadapter "github.com/Zubrium/core/v2/infrastructure/db/adapters/postgres"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestOfflineInitializeServerDatabases(t *testing.T) {
	for _, backend := range []string{"postgres", "mariadb"} {
		t.Run(backend, func(t *testing.T) {
			url := os.Getenv("TEST_OFFLINE_INIT_" + strings.ToUpper(backend) + "_URL")
			atlas := os.Getenv("TEST_ATLAS_BINARY")
			if url == "" {
				t.Skip("dedicated disposable database not configured")
			}
			if !strings.Contains(url, "/zubrium_core_qa_") || !strings.Contains(url, "_offline_init") || atlas == "" {
				t.Fatal("dedicated disposable database and Atlas required")
			}
			ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
			defer cancel()
			endpoint := OfflineEndpoint{Type: backend, URL: url}
			if err := InitializeOfflineDestination(ctx, endpoint, atlas, 30*time.Second, 0, true); err != nil {
				t.Fatal(err)
			}
			if err := InitializeOfflineDestination(ctx, endpoint, atlas, 30*time.Second, 0, true); err == nil {
				t.Fatal("existing destination accepted")
			}
			// Deliberate drift in this disposable database must not be adopted.
			if backend == "postgres" {
				pool, err := pgxpool.New(ctx, url)
				if err != nil {
					t.Fatal(err)
				}
				defer pool.Close()
				if _, err := pool.Exec(ctx, `ALTER TABLE access.users ADD COLUMN qa_drift TEXT`); err != nil {
					t.Fatal(err)
				}
				if err := pgadapter.Migrate(ctx, pool, atlas, 30*time.Second); err == nil {
					t.Fatal("PostgreSQL drift accepted")
				}
			} else {
				database, err := mariaadapter.OpenMariaDB(ctx, mariaadapter.MariaDBConfig{URL: url, MaxConnections: 2, ConnectTimeout: 5 * time.Second, MaxLifetime: time.Minute, MaxIdleTime: time.Minute})
				if err != nil {
					t.Fatal(err)
				}
				defer database.Close()
				if _, err := database.Exec(ctx, `ALTER TABLE access.users ADD COLUMN qa_drift TEXT`); err != nil {
					t.Fatal(err)
				}
				if err := mariaadapter.MigrateMariaDB(ctx, database, url, atlas, 30*time.Second); err == nil {
					t.Fatal("MariaDB drift accepted")
				}
			}
		})
	}
}
