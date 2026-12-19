package sqlite

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/Zubrium/core/migrations"
)

var schemaSQL = migrations.SQLiteSchema()

var expectedTables = []string{
	"access_users", "access_bootstrap", "access_credentials", "access_sessions", "access_groups", "access_grants",
	"files_objects", "files_memberships", "uploads_requests", "uploads_staged", "file_index_sets", "file_index_members",
	"engine_data_revision_seq", "engine_data_records", "coordination_runtime", "coordination_instances", "coordination_workflows", "coordination_tasks", "coordination_dependencies",
}

func migrate(ctx context.Context, db *sql.DB, allowCreate bool) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	var migrationTable int
	if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM sqlite_master WHERE type='table' AND name='core_schema_migrations'`).Scan(&migrationTable); err != nil {
		return err
	}
	if migrationTable == 0 {
		var count int
		if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'`).Scan(&count); err != nil {
			return err
		}
		if count != 0 {
			return errors.New("SQLite database contains unmanaged tables")
		}
		if !allowCreate {
			return errors.New("SQLite schema is not installed")
		}
		if _, err := tx.ExecContext(ctx, `CREATE TABLE core_schema_migrations(version INTEGER PRIMARY KEY, checksum TEXT NOT NULL, schema_fingerprint TEXT NOT NULL, applied_at TEXT NOT NULL)`); err != nil {
			return err
		}
		for _, statement := range strings.Split(schemaSQL, ";") {
			if strings.TrimSpace(statement) == "" {
				continue
			}
			if _, err := tx.ExecContext(ctx, statement); err != nil {
				return fmt.Errorf("apply SQLite schema: %w", err)
			}
		}
		fingerprint, err := physicalSchemaFingerprint(ctx, tx)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO core_schema_migrations(version,checksum,schema_fingerprint,applied_at) VALUES(?,?,?,core_now())`, schemaVersion, schemaChecksum, fingerprint); err != nil {
			return err
		}
	} else {
		var version int
		var checksum, fingerprint string
		if err := tx.QueryRowContext(ctx, `SELECT version,checksum,schema_fingerprint FROM core_schema_migrations ORDER BY version DESC LIMIT 1`).Scan(&version, &checksum, &fingerprint); err != nil {
			return errors.New("SQLite migration history is empty or invalid")
		}
		if version != schemaVersion || checksum != schemaChecksum {
			return errors.New("SQLite schema version or checksum is unsupported")
		}
		actualFingerprint, err := physicalSchemaFingerprint(ctx, tx)
		if err != nil {
			return err
		}
		if fingerprint != actualFingerprint {
			return errors.New("SQLite physical schema differs from its migration record")
		}
	}
	if err := verifyTables(ctx, tx); err != nil {
		return err
	}
	var sequenceValue, highestRevision int64
	if err := tx.QueryRowContext(ctx, `SELECT sequence.value,COALESCE(max(records.revision),0)
		FROM engine_data_revision_seq sequence LEFT JOIN engine_data_records records ON true
		WHERE sequence.singleton=1 GROUP BY sequence.value`).Scan(&sequenceValue, &highestRevision); err != nil || sequenceValue < highestRevision {
		return errors.New("SQLite engine data revision sequence is missing or behind stored records")
	}
	return tx.Commit()
}

func physicalSchemaFingerprint(ctx context.Context, tx *sql.Tx) (string, error) {
	rows, err := tx.QueryContext(ctx, `SELECT type,name,tbl_name,COALESCE(sql,'') FROM sqlite_master
		WHERE name NOT LIKE 'sqlite_%' AND name<>'core_schema_migrations' ORDER BY type,name`)
	if err != nil {
		return "", err
	}
	hash := sha256.New()
	for rows.Next() {
		var kind, name, table, ddl string
		if err := rows.Scan(&kind, &name, &table, &ddl); err != nil {
			_ = rows.Close()
			return "", err
		}
		_, _ = fmt.Fprintf(hash, "%s\x00%s\x00%s\x00%s\x00", kind, name, table, ddl)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return "", err
	}
	if err := rows.Close(); err != nil {
		return "", err
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}

func verifyTables(ctx context.Context, tx *sql.Tx) error {
	rows, err := tx.QueryContext(ctx, `SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name`)
	if err != nil {
		return err
	}
	actual := make([]string, 0, len(expectedTables)+1)
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			_ = rows.Close()
			return err
		}
		actual = append(actual, name)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	want := append(append([]string(nil), expectedTables...), "core_schema_migrations")
	sort.Strings(want)
	if len(actual) != len(want) {
		return fmt.Errorf("SQLite managed table count mismatch: got %d want %d", len(actual), len(want))
	}
	for i := range want {
		if actual[i] != want[i] {
			return errors.New("SQLite contains unknown or missing managed tables")
		}
	}
	return nil
}
