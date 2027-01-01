//go:build core_test_sources

package handlers

import (
	"testing"

	"github.com/Zubrium/core/v3/domain/data"
	pgadapter "github.com/Zubrium/core/v3/infrastructure/db/adapters/postgres"
	"github.com/Zubrium/core/v3/infrastructure/db/ephemeral"
	"github.com/jackc/pgx/v5/pgxpool"
)

type testModuleDataRepository struct{ data.Repository }

func TestRegisterModuleDataRequiresRegisteredEngineAndIssuesOnce(t *testing.T) {
	limits := ModuleDataLimits{MaxEphemeralRecords: 1024, MaxEphemeralBytes: 64 << 20, MaxPayloadBytes: 4096, MaxIndexBytes: 1024, MaxBatchBytes: 8192, MaxPageBytes: 1 << 20, MaxSelectors: 4, MaxSelectorValues: 8, MaxPageSize: 20, MaxBatchOperations: 10}
	mem, err := ephemeral.NewModuleData(limits.MaxEphemeralRecords, limits.MaxEphemeralBytes)
	if err != nil {
		t.Fatal(err)
	}
	defer mem.Close()
	runtime := &Runtime{
		moduleDataMemory:     mem,
		database:             pgadapter.WrapPostgreSQL(&pgxpool.Pool{}),
		registry:             NewRegistry(),
		moduleDataLimits:     limits,
		moduleDataRepository: testModuleDataRepository{},
	}
	descriptor := ModuleDataDescriptor{ModuleID: "engine.example", Namespaces: []ModuleDataNamespace{{Placement: Placement{Strategy: "single", Partitions: 1}, Mode: ModuleDataPersistent, Name: "records", ScopeTypes: []string{"global"}}}}
	if _, err := runtime.registerDataModule(descriptor); err == nil {
		t.Fatal("Core issued data capability to an unregistered module")
	}
	if err := runtime.Registry().Register("engine.example"); err != nil {
		t.Fatal(err)
	}
	if _, err := runtime.registerDataModule(descriptor); err != nil {
		t.Fatalf("registered engine could not receive its data capability: %v", err)
	}
	if _, err := runtime.registerDataModule(descriptor); err == nil {
		t.Fatal("Core issued the same module data capability twice")
	}
}

func TestRegisterModuleDataRejectsUnspecifiedAndUnknownModes(t *testing.T) {
	limits := ModuleDataLimits{MaxEphemeralRecords: 1024, MaxEphemeralBytes: 64 << 20, MaxPayloadBytes: 4096, MaxIndexBytes: 1024, MaxBatchBytes: 8192, MaxPageBytes: 1 << 20, MaxSelectors: 4, MaxSelectorValues: 8, MaxPageSize: 20, MaxBatchOperations: 10}
	mem, err := ephemeral.NewModuleData(limits.MaxEphemeralRecords, limits.MaxEphemeralBytes)
	if err != nil {
		t.Fatal(err)
	}
	defer mem.Close()
	r := &Runtime{moduleDataMemory: mem, database: pgadapter.WrapPostgreSQL(&pgxpool.Pool{}), registry: NewRegistry(), moduleDataLimits: limits, moduleDataRepository: testModuleDataRepository{}}
	if err := r.Registry().Register("engine.example"); err != nil {
		t.Fatal(err)
	}
	for _, mode := range []ModuleDataStorageMode{"", "unknown"} {
		desc := ModuleDataDescriptor{ModuleID: "engine.example", Namespaces: []ModuleDataNamespace{{Placement: Placement{Strategy: "single", Partitions: 1}, Mode: mode, Name: "records", ScopeTypes: []string{"global"}}}}
		if _, err := r.registerDataModule(desc); err == nil {
			t.Fatalf("accepted mode %q", mode)
		}
	}
}
