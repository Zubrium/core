//go:build core_test_sources

package repositories

import (
	"regexp"
	"strings"
	"testing"

	pgadapter "github.com/Zubrium/core/v3/infrastructure/db/adapters/postgres"
)

// A clean install creates bounded context schemas described by SPEC-core-architecture.
func TestInitialAtlasSchemaCreatesBoundedContextTables(t *testing.T) {
	schema := strings.ToLower(currentSchema(t))
	for _, table := range pgadapter.CoreSchemaTables {
		pattern := regexp.MustCompile(`(?m)\bcreate\s+table\s+` + regexp.QuoteMeta(table) + `\s*\(`)
		if !pattern.MatchString(schema) {
			t.Errorf("current Atlas history does not create %s", table)
		}
	}
	if regexp.MustCompile(`(?m)\bcreate\s+(?:table|sequence)\s+(?:core\.)`).MatchString(schema) {
		t.Error("clean Atlas baseline unexpectedly creates objects in retired core schema")
	}
}
