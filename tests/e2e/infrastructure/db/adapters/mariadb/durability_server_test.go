//go:build core_test_sources

package mariadb

import (
	"context"
	"errors"
	"net/url"
	"os"
	"regexp"
	"testing"
	"time"
)

func TestMariaDBDurabilityOnDisposableServer(t *testing.T) {
	raw, id := os.Getenv("CORE_TEST_DURABILITY_MARIADB"), os.Getenv("CORE_TEST_DURABILITY_RUN")
	if raw == "" {
		t.Skip("disposable MariaDB durability server not configured")
	}
	u, err := url.Parse(raw)
	if err != nil || !regexp.MustCompile(`^[a-f0-9]{16}$`).MatchString(id) ||
		u.Hostname() != "127.0.0.1" || u.Path != "/core_qa_durability_"+id {
		t.Fatal("invalid disposable MariaDB target")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	durable, openErr := OpenDurableMariaDB(ctx, MariaDBConfig{
		URL: raw, MaxConnections: 1, ConnectTimeout: 5 * time.Second,
		MaxLifetime: time.Minute, MaxIdleTime: time.Minute,
	})
	if os.Getenv("CORE_TEST_DURABILITY_UNSAFE") == "1" {
		if openErr == nil {
			_ = durable.Close()
			t.Fatal("unsafe physical connection accepted")
		}
		var inspection durabilityInspectionError
		if !errors.As(openErr, &inspection) {
			t.Fatalf("expected durability rejection, got %v", openErr)
		}
	} else {
		if openErr != nil {
			t.Fatalf("open durable pool: %v", openErr)
		}
		defer durable.Close()
	}

}
