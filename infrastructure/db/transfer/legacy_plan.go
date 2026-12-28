package transfer

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/Zubrium/core/v3/infrastructure/db/adapters"
	pgadapter "github.com/Zubrium/core/v3/infrastructure/db/adapters/postgres"
	sqliteadapter "github.com/Zubrium/core/v3/infrastructure/db/adapters/sqlite"
	"gorm.io/gorm"
)

// The v2.0.1 baseline is deliberately pinned. The v3 runtime never opens it.
const legacyFormat = "zubrium-core/1"

var legacyAtlas = map[string]string{
	"postgres": "LBb1FJkpvvjhRpnarMyWOvGvka9LijiUvOw2LNxPYKg=",
	"sqlite":   "O3ODOPZsl1mGoHC4wv+48rBfDI7mVlbPbWcJdI7c2vQ=",
	"mariadb":  "XKP2qpYzAzP2NIMQfLHhmRbzA4aklrVr6JiHNQgy0z8=",
}

// Columns are the v2.0.1 contract. New v3 fields require explicit initialization
// during an upgrade and must never be selected from a v2 database.
var legacyTables = []transferTable{
	transferDefinition("access.users", "id:u name:s active:b can_manage_administrators:b access_epoch:i created_at:t"),
	transferDefinition("access.bootstrap", "singleton:b user_id:u"),
	transferDefinition("access.credentials", "id:u user_id:u secret_hash:x expires_at:t revoked_at:t created_at:t"),
	transferDefinition("access.sessions", "id:u credential_id:u token_hash:x created_at:t last_seen_at:t idle_expires_at:t absolute_expires_at:t revoked_at:t"),
	transferDefinition("access.groups", "group_key:s active:b"),
	transferDefinition("access.grants", "user_id:u group_key:s access_level:i"),
	transferDefinition("files.objects", "id:u object_key:u metadata:j content_type:s size_bytes:i sha256:x revision:i state:s updated_at:t"),
	transferDefinition("files.memberships", "object_id:u group_key:s"),
	transferDefinition("uploads.requests", "user_id:u request_key:u request_hash:x object_id:u state:s updated_at:t"),
	transferDefinition("uploads.staged", "id:u object_key:u user_id:u group_keys:a size_bytes:i sha256:x state:s updated_at:t"),
	transferDefinition("file_index.sets", "id:u namespace:s name:s management_group:s revision:i created_at:t updated_at:t"),
	transferDefinition("file_index.members", "set_id:u object_id:u"),
	transferDefinition("data.records", "engine_id:s namespace:s scope_type:s scope_id:s record_key:s payload:j payload_version:i index_data:j revision:i expires_at:t created_at:t updated_at:t"),
	transferDefinition("coordination.runtime", "singleton:b fingerprint:s epoch:i"),
	transferDefinition("coordination.instances", "instance_id:u config_epoch:i lease_until:t"),
	transferDefinition("coordination.workflows", "workflow_id:u root_task_id:u owner_class_id:s idempotency_key:s input_hash:x config_epoch:i state:s result:j created_at:t updated_at:t expires_at:t"),
	transferDefinition("coordination.tasks", "task_id:u workflow_id:u task_kind:s task_class_id:s operation_id:s contract_version:i parent_task_id:u emission_key:s payload:j result:j state:s attempts:i max_attempts:i available_at:t lease_owner:u lease_until:t fencing_token:i config_epoch:i error_code:s created_at:t updated_at:t"),
	transferDefinition("coordination.dependencies", "workflow_id:u task_id:u depends_on:u"),
}

type LegacyPlan struct {
	AdoptedWorkflows  int64                 `json:"adopted_workflows"`
	Format            string                `json:"format"`
	Dialect           string                `json:"dialect"`
	RevisionHighWater int64                 `json:"revision_high_water"`
	Tables            []TransferTableResult `json:"tables"`
}

// PlanLegacyDatabase reads a sealed v2.0.1 snapshot without modifying it.
// It does not activate a destination or verify external object bytes.
func PlanLegacyDatabase(ctx context.Context, source OfflineEndpoint, offlineConfirmed bool) (LegacyPlan, error) {
	plan := LegacyPlan{Format: legacyFormat, Dialect: source.Type, Tables: []TransferTableResult{}}
	if ctx == nil || !offlineConfirmed || legacyAtlas[source.Type] == "" {
		return plan, errors.New("explicit offline confirmation and supported v2 source required")
	}
	src, err := openOffline(ctx, source, true)
	if err != nil {
		return plan, err
	}
	defer src.close()
	tx := src.orm.WithContext(ctx).Begin(&sql.TxOptions{Isolation: sql.LevelSerializable, ReadOnly: true})
	if tx.Error != nil {
		return plan, errors.New("start legacy snapshot failed")
	}
	defer tx.Rollback()
	if err = verifyLegacy(ctx, tx, source.Type); err != nil {
		return plan, err
	}
	if err = verifyNoLiveInstances(tx, source.Type); err != nil {
		return plan, err
	}
	plan.RevisionHighWater, err = transferHighWater(tx, source.Type)
	if err != nil {
		return plan, err
	}
	var maxRevision int64
	if err = tx.Raw("SELECT COALESCE(MAX(revision),0) FROM " + transferName("data.records", source.Type)).Scan(&maxRevision).Error; err != nil || maxRevision > plan.RevisionHighWater {
		return plan, errors.New("legacy revision allocator is behind stored records")
	}
	for _, t := range legacyTables {
		result, e := transferRows(tx, nil, t, source.Type, source.Type)
		if e != nil {
			return plan, fmt.Errorf("read legacy table %s failed", t.name)
		}
		plan.Tables = append(plan.Tables, result)
	}
	return plan, nil
}

func verifyLegacy(ctx context.Context, tx *gorm.DB, dialect string) error {
	history, column := "public.atlas_schema_revisions", "hash"
	sealTable, sealColumn := "coordination.schema_state", "fingerprint"
	if dialect == "sqlite" {
		history, column = "core_schema_migrations", "checksum"
		sealTable, sealColumn = history, "schema_fingerprint"
	}
	if dialect == "mariadb" {
		history = "atlas_schema_revisions"
		sealTable = "core_schema_state"
	}
	var count int64
	if err := tx.Raw("SELECT count(*) FROM " + history).Scan(&count).Error; err != nil || count != 1 {
		return adapters.ErrDirtyDatabase
	}
	var hash string
	if err := tx.Raw("SELECT " + column + " FROM " + history + " WHERE version='001'").Scan(&hash).Error; err != nil || strings.TrimPrefix(hash, "h1:") != legacyAtlas[dialect] {
		return adapters.ErrDirtyDatabase
	}
	var format, stored string
	query := "SELECT format_id," + sealColumn + " FROM " + sealTable
	if dialect != "sqlite" {
		query += " WHERE singleton=true"
	}
	if err := tx.Raw(query).Row().Scan(&format, &stored); err != nil || format != legacyFormat || stored == "" {
		return adapters.ErrDirtyDatabase
	}
	// Verify all physical tables, including the seal and Atlas history.
	expected := make([]string, 0, len(legacyTables)+2)
	for _, t := range legacyTables {
		expected = append(expected, transferName(t.name, dialect))
	}
	expected = append(expected, transferName("coordination.transfer_state", dialect))
	if dialect == "postgres" {
		expected = append(expected, "coordination.schema_state", "public.atlas_schema_revisions")
	} else if dialect == "sqlite" {
		expected = append(expected, "data_revision_seq", history)
	} else {
		expected = append(expected, "data_revision_seq", sealTable, history)
	}
	var names []string
	var q string
	switch dialect {
	case "sqlite":
		q = "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
	case "mariadb":
		q = "SELECT table_name FROM information_schema.tables WHERE table_schema=DATABASE() AND table_type='BASE TABLE'"
	case "postgres":
		q = "SELECT table_schema||'.'||table_name FROM information_schema.tables WHERE table_schema NOT IN ('pg_catalog','information_schema') AND table_type='BASE TABLE'"
	default:
		return adapters.ErrDirtyDatabase
	}
	if err := tx.Raw(q).Scan(&names).Error; err != nil {
		return adapters.ErrDirtyDatabase
	}
	sort.Strings(names)
	sort.Strings(expected)
	if len(names) != len(expected) {
		return adapters.ErrDirtyDatabase
	}
	for i := range names {
		if names[i] != expected[i] {
			return adapters.ErrDirtyDatabase
		}
	}
	// Use the same physical fingerprint algorithms as the v2 runtime.
	raw, ok := tx.Statement.ConnPool.(*sql.Tx)
	if !ok {
		return adapters.ErrDirtyDatabase
	}
	var actual string
	var err error
	switch dialect {
	case "sqlite":
		actual, err = sqliteadapter.PhysicalSchemaFingerprint(ctx, raw)
	case "postgres":
		if _, err = raw.ExecContext(ctx, "SET LOCAL search_path TO pg_catalog"); err != nil {
			return adapters.ErrDirtyDatabase
		}
		rows, e := raw.QueryContext(ctx, pgadapter.PostgresSchemaDefinitions)
		if e != nil {
			return adapters.ErrDirtyDatabase
		}
		actual, err = pgadapter.ReadPostgresSchemaFingerprint(rows)
		_ = rows.Close()
	case "mariadb":
		h := sha256.New()
		for _, name := range names {
			if name == history {
				continue
			}
			var table, ddl string
			if err = raw.QueryRowContext(ctx, "SHOW CREATE TABLE `"+name+"`").Scan(&table, &ddl); err != nil {
				return adapters.ErrDirtyDatabase
			}
			fmt.Fprintf(h, "%d:%s%d:%s", len(table), table, len(ddl), ddl)
		}
		actual = hex.EncodeToString(h.Sum(nil))
	}
	if err != nil || actual != stored {
		return adapters.ErrDirtyDatabase
	}
	var transferring int64
	if err := tx.Raw("SELECT count(*) FROM " + transferName("coordination.transfer_state", dialect)).Scan(&transferring).Error; err != nil || transferring != 0 {
		return adapters.ErrDirtyDatabase
	}
	return nil
}
