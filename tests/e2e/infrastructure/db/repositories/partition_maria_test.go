//go:build core_test_sources

package repositories

import (
	"context"
	"os"
	"testing"
	"time"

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
