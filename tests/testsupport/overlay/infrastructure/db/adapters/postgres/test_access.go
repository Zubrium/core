//go:build core_test_sources

package postgres

import (
	"github.com/Zubrium/core/v2/infrastructure/db"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestNativePool(p db.Pool) *pgxpool.Pool { return p.(*gormPostgres).pool }

var CoreSchemas = coreSchemas
var CoreSchemaRelations = coreSchemaRelations
var CoreSchemaTables = coreSchemaTables
var AtlasErrorDetails = atlasErrorDetails
var AtlasURLForSchema = atlasURLForSchema
var ContainsString = containsString
