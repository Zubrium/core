package mariadb

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"os/exec"
	"regexp"
	"sort"
	"strings"
	"time"

	"ariga.io/atlas/sql/migrate"
	"github.com/Zubrium/core/v3/infrastructure/db/adapters"
)

var mariaTableName = regexp.MustCompile(`^[a-z][a-z0-9_]*$`)
var mariaTables = []string{
	"access_users", "access_bootstrap", "access_credentials", "access_sessions", "access_groups", "access_grants",
	"files_objects", "files_memberships", "files_block_manifests", "files_replica_targets", "uploads_requests", "uploads_staged", "file_index_sets", "file_index_members",
	"data_records", "data_revision_seq", "coordination_runtime", "coordination_instances", "coordination_workflows",
	"coordination_tasks", "coordination_dependencies", "coordination_placements", "coordination_partition_streams", "coordination_partition_journal", "coordination_partition_fences", "coordination_partition_migrations", "coordination_partition_claims", "core_schema_state",
	"coordination_transfer_state", "coordination_admission_locks", "coordination_shards", "coordination_shard_audit", "coordination_shard_identity",
}

func ValidateMariaDBURLs(runtimeURL, migrationURL string) error {
	r, err := MariaURLConfig(runtimeURL)
	if err != nil {
		return err
	}
	m, err := MariaURLConfig(migrationURL)
	if err != nil {
		return err
	}
	if r.Addr != m.Addr || r.DBName != m.DBName || r.User == m.User {
		return errors.New("MariaDB runtime and migration require distinct users on the same database")
	}
	return nil
}

// MigrateMariaDB accepts an empty database or an already sealed Core schema.
// DDL is performed exclusively by the pinned Atlas executable.
func MigrateMariaDB(ctx context.Context, d *MariaDB, databaseURL, atlasBinary string, timeout time.Duration) error {
	if ctx == nil || d == nil || d.sql == nil || timeout <= 0 || atlasBinary == "" {
		return errors.New("invalid MariaDB migration configuration")
	}
	cfg, err := MariaURLConfig(databaseURL)
	if err != nil {
		return err
	}
	dir, err := adapters.LoadAtlasMigrationDir("history/mariadb")
	if err != nil {
		return err
	}
	if err := migrate.Validate(dir); err != nil {
		return fmt.Errorf("validate MariaDB Atlas history: %w", err)
	}
	conn, err := d.sql.Conn(ctx)
	if err != nil {
		return classifyMariaError(err)
	}
	defer conn.Close()
	lockName := mariaLockName("atlas-mariadb:" + cfg.DBName)
	lockCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	for {
		var locked sql.NullInt64
		if err := conn.QueryRowContext(lockCtx, "SELECT GET_LOCK(?,0)", lockName).Scan(&locked); err != nil || !locked.Valid {
			return errors.New("acquire MariaDB migration lock failed")
		}
		if locked.Int64 == 1 {
			break
		}
		if !adapters.WaitListener(lockCtx, 10*time.Millisecond) {
			return lockCtx.Err()
		}
	}
	defer func() {
		release, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		var ok sql.NullInt64
		if err := conn.QueryRowContext(release, "SELECT RELEASE_LOCK(?)", lockName).Scan(&ok); err != nil || !ok.Valid || ok.Int64 != 1 {
			_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		}
	}()
	tables, err := MariaSchemaTables(ctx, conn)
	if err != nil {
		return err
	}
	fresh := len(tables) == 0
	if !fresh {
		if err := verifyMariaSeal(ctx, conn, tables); err != nil {
			return err
		}
	}
	var previousVersion string
	if !fresh {
		if err := conn.QueryRowContext(ctx, "SELECT version FROM atlas_schema_revisions ORDER BY version DESC LIMIT 1").Scan(&previousVersion); err != nil {
			return adapters.ErrDirtyDatabase
		}
	}
	binary, err := exec.LookPath(atlasBinary)
	if err != nil {
		return errors.New("Atlas executable unavailable")
	}
	version := exec.CommandContext(ctx, binary, "version")
	version.Env = adapters.AtlasEnvironment(adapters.AtlasEnvironmentConfig{})
	output, err := version.Output()
	if err != nil || !adapters.IsPinnedAtlasVersion(string(output)) {
		return fmt.Errorf("Atlas CLI must be version %s", adapters.AtlasVersion)
	}
	stage, cleanup, err := adapters.StageAtlasFiles("mariadb")
	if err != nil {
		return err
	}
	defer cleanup()
	u, _ := url.Parse(databaseURL)
	u.Scheme = "mysql"
	configURL := (&url.URL{Scheme: "file", Path: stage + "/atlas.hcl"}).String()
	dirURL := (&url.URL{Scheme: "file", Path: stage + "/history/mariadb"}).String()
	cmd := exec.CommandContext(ctx, binary, "migrate", "apply", "--config", configURL, "--env", "mariadb", "--dir", dirURL, "--lock-timeout", timeout.String())
	cmd.Dir = stage
	cmd.Env = adapters.AtlasEnvironment(adapters.AtlasEnvironmentConfig{MigrationDatabaseURL: u.String()})
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("MariaDB Atlas migration failed (exit %d)", adapters.ExitCode(err))
	}
	var appliedVersion string
	if err := conn.QueryRowContext(ctx, "SELECT version FROM atlas_schema_revisions ORDER BY version DESC LIMIT 1").Scan(&appliedVersion); err != nil || !adapters.KnownAtlasVersion("mariadb", appliedVersion) {
		return adapters.ErrDirtyDatabase
	}
	if fresh || appliedVersion != previousVersion {
		tables, err = MariaSchemaTables(ctx, conn)
		if err != nil {
			return err
		}
		if err := verifyMariaInventory(tables); err != nil {
			return err
		}
		fingerprint, err := mariaSchemaFingerprint(ctx, conn, tables)
		if err != nil {
			return err
		}
		if _, err := conn.ExecContext(ctx, "INSERT INTO core_schema_state(singleton,format_id,fingerprint) VALUES(1,?,?) ON DUPLICATE KEY UPDATE format_id=VALUES(format_id),fingerprint=VALUES(fingerprint)", adapters.SchemaFormatID, fingerprint); err != nil {
			return errors.New("seal MariaDB schema failed")
		}
	}
	tables, err = MariaSchemaTables(ctx, conn)
	if err != nil {
		return err
	}
	return VerifyMariaSchema(ctx, conn, tables)
}

func MariaSchemaTables(ctx context.Context, conn *sql.Conn) ([]string, error) {
	rows, err := conn.QueryContext(ctx, "SELECT TABLE_NAME,TABLE_TYPE FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() ORDER BY TABLE_NAME")
	if err != nil {
		return nil, errors.New("inspect MariaDB schema failed")
	}
	defer rows.Close()
	var result []string
	for rows.Next() {
		var name, kind string
		if err := rows.Scan(&name, &kind); err != nil {
			return nil, err
		}
		if kind != "BASE TABLE" || !mariaTableName.MatchString(name) {
			return nil, adapters.ErrDirtyDatabase
		}
		result = append(result, name)
	}
	sort.Strings(result)
	return result, rows.Err()
}
func verifyMariaInventory(tables []string) error {
	expected := append(append([]string(nil), mariaTables...), "atlas_schema_revisions")
	sort.Strings(expected)
	if len(tables) != len(expected) {
		return adapters.ErrDirtyDatabase
	}
	for i := range expected {
		if tables[i] != expected[i] {
			return adapters.ErrDirtyDatabase
		}
	}
	return nil
}
func VerifyMariaSchema(ctx context.Context, conn *sql.Conn, tables []string) error {
	if err := verifyMariaInventory(tables); err != nil {
		return err
	}
	return verifyMariaSeal(ctx, conn, tables)
}

// The previous release's sealed inventory may differ from the current one.
// Verify its seal before Atlas runs, then require the current inventory after it.
func verifyMariaSeal(ctx context.Context, conn *sql.Conn, tables []string) error {
	var version, hash string
	var applied, total int
	if err := conn.QueryRowContext(ctx, "SELECT version,hash,applied,total FROM atlas_schema_revisions ORDER BY version DESC LIMIT 1").Scan(&version, &hash, &applied, &total); err != nil ||
		!adapters.ValidAtlasRevision("mariadb", version, hash) || applied != total || total == 0 {
		return adapters.ErrDirtyDatabase
	}
	var stored, format string
	if err := conn.QueryRowContext(ctx, "SELECT format_id,fingerprint FROM core_schema_state WHERE singleton=1").Scan(&format, &stored); err != nil || format != adapters.SchemaFormatID {
		return adapters.ErrDirtyDatabase
	}
	actual, err := mariaSchemaFingerprint(ctx, conn, tables)
	if err != nil || stored != actual {
		return adapters.ErrDirtyDatabase
	}
	var transferring int
	if err := conn.QueryRowContext(ctx, "SELECT count(*) FROM coordination_transfer_state").Scan(&transferring); err != nil || transferring != 0 {
		return errors.New("Core database is quarantined for an incomplete offline transfer")
	}
	return nil
}
func mariaSchemaFingerprint(ctx context.Context, conn *sql.Conn, tables []string) (string, error) {
	hash := sha256.New()
	for _, name := range tables {
		if name == "atlas_schema_revisions" {
			continue
		}
		if !mariaTableName.MatchString(name) {
			return "", adapters.ErrDirtyDatabase
		}
		var table, ddl string
		if err := conn.QueryRowContext(ctx, "SHOW CREATE TABLE `"+name+"`").Scan(&table, &ddl); err != nil {
			return "", err
		}
		fmt.Fprintf(hash, "%d:%s%d:%s", len(table), table, len(ddl), ddl)
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}

// ValidateMariaRuntimeAccess rejects global, schema and role grants and requires
// only table-level DML, with read-only access to the schema seal.
func ValidateMariaRuntimeAccess(ctx context.Context, d *MariaDB) error {
	if d == nil || d.sql == nil {
		return errors.New("nil MariaDB")
	}
	conn, err := d.sql.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	tables, err := MariaSchemaTables(ctx, conn)
	if err != nil {
		return err
	}
	if err := VerifyMariaSchema(ctx, conn, tables); err != nil {
		return err
	}
	var database string
	if err := conn.QueryRowContext(ctx, "SELECT DATABASE()").Scan(&database); err != nil || !mariaTableName.MatchString(database) {
		return errors.New("invalid MariaDB database")
	}
	rows, err := conn.QueryContext(ctx, "SHOW GRANTS FOR CURRENT_USER")
	if err != nil {
		return errors.New("inspect MariaDB grants failed")
	}
	defer rows.Close()
	grants := make(map[string]map[string]bool)
	pattern := regexp.MustCompile("^GRANT (.+) ON \\x60" + regexp.QuoteMeta(database) + "\\x60\\.\\x60([a-z_]+)\\x60 TO ")
	for rows.Next() {
		var grant string
		if err := rows.Scan(&grant); err != nil {
			return err
		}
		if strings.HasPrefix(grant, "GRANT USAGE ON *.* TO ") && !strings.Contains(grant, "WITH GRANT OPTION") {
			continue
		}
		match := pattern.FindStringSubmatch(grant)
		if len(match) != 3 || strings.Contains(grant, "WITH GRANT OPTION") {
			return errors.New("unsafe MariaDB runtime grants")
		}
		if grants[match[2]] == nil {
			grants[match[2]] = make(map[string]bool)
		}
		for _, privilege := range strings.Split(match[1], ", ") {
			if privilege != "SELECT" && privilege != "INSERT" && privilege != "UPDATE" && privilege != "DELETE" {
				return errors.New("unsafe MariaDB runtime privilege")
			}
			grants[match[2]][privilege] = true
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(grants) != len(mariaTables)+1 || len(grants["atlas_schema_revisions"]) != 1 || !grants["atlas_schema_revisions"]["SELECT"] {
		return errors.New("MariaDB runtime grants do not match Core tables")
	}
	for _, table := range mariaTables {
		readOnly := table == "core_schema_state" || table == "coordination_transfer_state"
		if !grants[table]["SELECT"] || (!readOnly && (!grants[table]["INSERT"] || !grants[table]["UPDATE"] || !grants[table]["DELETE"])) ||
			(readOnly && len(grants[table]) != 1) {
			return errors.New("MariaDB runtime grants do not match Core permissions")
		}
	}
	return nil
}

func (database *MariaDB) CheckEmptyDestination(ctx context.Context) error {
	conn, err := database.sql.Conn(ctx)
	if err != nil {
		return errors.New("inspect MariaDB destination failed")
	}
	tables, inspectErr := MariaSchemaTables(ctx, conn)
	var otherObjects, users int
	if inspectErr == nil {
		inspectErr = conn.QueryRowContext(ctx, `SELECT
				(SELECT count(*) FROM information_schema.ROUTINES WHERE ROUTINE_SCHEMA=DATABASE()) +
				(SELECT count(*) FROM information_schema.EVENTS WHERE EVENT_SCHEMA=DATABASE()) +
				(SELECT count(*) FROM information_schema.TRIGGERS WHERE TRIGGER_SCHEMA=DATABASE()),
				(SELECT count(*) FROM information_schema.PROCESSLIST WHERE DB=DATABASE() AND ID<>CONNECTION_ID())`).Scan(&otherObjects, &users)
	}
	_ = conn.Close()
	if inspectErr != nil || len(tables) != 0 || otherObjects != 0 || users != 0 {
		return errors.New("MariaDB destination must be empty and unused")
	}
	return nil
}
