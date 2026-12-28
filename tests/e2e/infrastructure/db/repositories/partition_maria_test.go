//go:build core_test_sources

package repositories

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/infrastructure/db"
	mariaadapter "github.com/Zubrium/core/v3/infrastructure/db/adapters/mariadb"
)

func TestMariaPartitionImageRestrictedRuntime(t *testing.T) {
	url := os.Getenv("TEST_PARTITION_RUNTIME_MARIA_URL")
	if url == "" {
		t.Skip("requires a disposable MariaDB runtime role")
	}
	database, err := mariaadapter.OpenMariaDB(context.Background(), mariaadapter.MariaDBConfig{
		URL: url, MinConnections: 0, MaxConnections: 4, ConnectTimeout: 5 * time.Second, MaxLifetime: time.Minute, MaxIdleTime: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	testPartitionImageOnPool(t, database)
}

func TestMariaPartitionMigrationWorkflow(t *testing.T) {
	urls := []string{os.Getenv("TEST_PARTITION_MARIA_CATALOG_URL"), os.Getenv("TEST_PARTITION_MARIA_SOURCE_URL"), os.Getenv("TEST_PARTITION_MARIA_TARGET_URL")}
	for _, url := range urls {
		if url == "" {
			t.Skip("requires three disposable MariaDB databases")
		}
	}
	var pools []db.Pool
	for _, url := range urls {
		database, err := mariaadapter.OpenMariaDB(context.Background(), mariaadapter.MariaDBConfig{
			URL: url, MinConnections: 0, MaxConnections: 4, ConnectTimeout: 5 * time.Second, MaxLifetime: time.Minute, MaxIdleTime: time.Minute,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer database.Close()
		pools = append(pools, database)
	}
	testPartitionMigrationWorkflow(t, pools[0], pools[1], pools[2])
}
