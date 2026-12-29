//go:build core_test_sources

package repositories

import (
	"testing"

	app "github.com/Zubrium/core/v3/application/data"
	"github.com/Zubrium/core/v3/application/routing"
	d "github.com/Zubrium/core/v3/domain/data"
	"github.com/Zubrium/core/v3/infrastructure/db"
)

// These fixtures use only the explicitly validated, loopback-only,
// non-privileged disposable databases provisioned by migrations.yml.
func remoteQuotaFixture(t *testing.T, pools map[string]db.Pool) (*routing.Snapshot, app.ModuleDataDescriptor, app.ModuleDataLimits) {
	t.Helper()
	return quotaFixtureWithRepositories(t, map[string]d.Repository{
		"left":  ModuleDataRepository{Pool: pools["catalog"]},
		"right": ModuleDataRepository{Pool: pools["one"]},
	})
}

func TestPostgresEventQuotaLostAcknowledgements(t *testing.T) {
	pools := postgresFourShardPools(t)
	testEventQuotaLostAcknowledgements(t, func(t *testing.T) (*routing.Snapshot, app.ModuleDataDescriptor, app.ModuleDataLimits) {
		return remoteQuotaFixture(t, pools)
	})
}

func TestMariaEventQuotaLostAcknowledgements(t *testing.T) {
	pools := mariaFourShardPools(t)
	testEventQuotaLostAcknowledgements(t, func(t *testing.T) (*routing.Snapshot, app.ModuleDataDescriptor, app.ModuleDataLimits) {
		return remoteQuotaFixture(t, pools)
	})
}

func TestPostgresEventQuotaReturnLostAcknowledgements(t *testing.T) {
	pools := postgresFourShardPools(t)
	testEventQuotaReturnLostAcknowledgements(t, func(t *testing.T) (*routing.Snapshot, app.ModuleDataDescriptor, app.ModuleDataLimits) {
		return remoteQuotaFixture(t, pools)
	})
}

func TestMariaEventQuotaReturnLostAcknowledgements(t *testing.T) {
	pools := mariaFourShardPools(t)
	testEventQuotaReturnLostAcknowledgements(t, func(t *testing.T) (*routing.Snapshot, app.ModuleDataDescriptor, app.ModuleDataLimits) {
		return remoteQuotaFixture(t, pools)
	})
}
