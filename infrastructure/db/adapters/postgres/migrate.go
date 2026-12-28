// Package postgres implements Core metadata persistence. Atlas SQL is the only
// source of schema DDL; this package validates database state and invokes Atlas.
package postgres

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"ariga.io/atlas/sql/migrate"
	sqldb "github.com/Zubrium/core/v3/infrastructure/db"
	"github.com/Zubrium/core/v3/infrastructure/db/adapters"
	"github.com/jackc/pgx/v5/pgxpool"
)

var coreSchemas = []string{"access", "files", "uploads", "file_index", "data", "coordination"}

var coreSchemaTables = []string{
	"access.users", "access.bootstrap", "access.credentials", "access.sessions", "access.groups", "access.grants",
	"files.objects", "files.memberships", "files.block_manifests", "files.replica_targets",
	"uploads.requests", "uploads.staged",
	"file_index.sets", "file_index.members",
	"data.records",
	"coordination.runtime", "coordination.instances", "coordination.workflows", "coordination.tasks", "coordination.dependencies", "coordination.placements", "coordination.partition_streams", "coordination.partition_journal", "coordination.partition_fences", "coordination.partition_migrations", "coordination.partition_claims", "coordination.admission_locks", "coordination.shards", "coordination.shard_audit", "coordination.shard_identity",
	"coordination.transfer_state", "coordination.schema_state",
}

var coreSchemaRelations = append(append([]string(nil), coreSchemaTables...), "data.revision_seq")

var atlasURLPattern = regexp.MustCompile(`(?i)\bpostgres(?:ql)?://[^\s"'<>]+`)
var atlasPasswordPattern = regexp.MustCompile(`(?i)\b(password\s*[=:]\s*)(?:'[^']*'|"[^"]*"|[^\s,;]+)`)

// Migrate validates the embedded clean baseline, refuses unknown or unmanaged
// application objects before Atlas can execute DDL, and applies one migration
// history to a fresh database. Existing Core databases are never converted.
func Migrate(ctx context.Context, pool *pgxpool.Pool, atlasBinary string, lockTimeout time.Duration) error {
	if pool == nil {
		return errors.New("postgres: nil pool")
	}
	if pool.Config().MaxConns < 2 {
		return errors.New("Core Atlas migrations require at least two database connections")
	}
	if strings.TrimSpace(atlasBinary) == "" || lockTimeout <= 0 {
		return errors.New("postgres: Atlas binary and lock timeout must be configured")
	}
	if err := validateMigrations(); err != nil {
		return err
	}
	pgConn, err := pool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("acquire Core migration lock connection: %w", err)
	}
	conn := WrapPostgreSQLConn(pgConn)
	const migrationLock = "zubrium-core-atlas-baseline-v3"
	lockCtx, cancelLock := context.WithTimeout(ctx, lockTimeout)
	defer cancelLock()
	if err := sqldb.LockAdvisory(lockCtx, conn, migrationLock); err != nil {
		conn.Release()
		return fmt.Errorf("acquire Core migration lock: %w", err)
	}
	defer sqldb.ReleaseAdvisoryLocks(conn, []string{migrationLock})
	var fresh bool
	if err := pool.QueryRow(ctx, "SELECT to_regclass('public.atlas_schema_revisions') IS NULL").Scan(&fresh); err != nil {
		return errors.New("inspect PostgreSQL migration history failed")
	}
	if err := ensureEmptyOrAtlasManaged(ctx, pool, false); err != nil {
		return err
	}
	if !fresh {
		if err := verifyPostgresSchemaState(ctx, pool); err != nil {
			return err
		}
	}
	var previousVersion string
	if !fresh {
		var hash string
		var applied, total int
		if err := pool.QueryRow(ctx, "SELECT version,hash,applied,total FROM public.atlas_schema_revisions ORDER BY version DESC LIMIT 1").Scan(&previousVersion, &hash, &applied, &total); err != nil || applied != total || total == 0 || !adapters.ValidAtlasRevision("postgres", previousVersion, hash) {
			return errors.New("inspect PostgreSQL Atlas revision failed")
		}
		if !adapters.KnownAtlasVersion("postgres", previousVersion) {
			return adapters.ErrDirtyDatabase
		}
	}
	var runtimeRoleExists bool
	if err := pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname='zubrium_core_runtime')`).Scan(&runtimeRoleExists); err != nil {
		return fmt.Errorf("inspect Core runtime database role: %w", err)
	}
	if !runtimeRoleExists {
		return errors.New("PostgreSQL role zubrium_core_runtime must be provisioned before applying Core Atlas migrations")
	}
	binary, err := exec.LookPath(atlasBinary)
	if err != nil {
		return fmt.Errorf("locate Atlas executable: %w", err)
	}
	versionCommand := exec.CommandContext(ctx, binary, "version")
	versionCommand.Env = adapters.AtlasEnvironment(adapters.AtlasEnvironmentConfig{})
	versionOutput, versionErr := versionCommand.CombinedOutput()
	if versionErr != nil || !adapters.IsPinnedAtlasVersion(string(versionOutput)) {
		return fmt.Errorf("atlas CLI must be version %s", adapters.AtlasVersion)
	}
	databaseURL := pool.Config().ConnString()
	migrationURL, err := atlasURLForSchema(databaseURL, "public")
	if err != nil {
		return fmt.Errorf("scope Core Atlas migration URL: %w", err)
	}
	stage, cleanup, err := adapters.StageAtlasFiles("postgres")
	if err != nil {
		return err
	}
	defer cleanup()
	configURL := (&url.URL{Scheme: "file", Path: filepath.Join(stage, "atlas.hcl")}).String()
	dirURL := (&url.URL{Scheme: "file", Path: filepath.Join(stage, "history", "postgres")}).String()
	cmd := exec.CommandContext(ctx, binary, "migrate", "apply", "--config", configURL,
		"--env", "postgres", "--dir", dirURL, "--lock-timeout", lockTimeout.String(), "--revisions-schema", "public")
	cmd.Dir = stage
	cmd.Env = adapters.AtlasEnvironment(adapters.AtlasEnvironmentConfig{
		MigrationDatabaseURL: migrationURL,
	})
	output, err := cmd.CombinedOutput()
	if err != nil {
		detail := atlasErrorDetails(string(output))
		if detail == "" {
			detail = err.Error()
		}
		return fmt.Errorf("atlas Core migration failed (exit %d): %s: %w", adapters.ExitCode(err), detail, err)
	}
	var appliedVersion string
	if err := pool.QueryRow(ctx, "SELECT version FROM public.atlas_schema_revisions ORDER BY version DESC LIMIT 1").Scan(&appliedVersion); err != nil {
		return errors.New("inspect applied PostgreSQL Atlas revision failed")
	}
	if !adapters.KnownAtlasVersion("postgres", appliedVersion) {
		return adapters.ErrDirtyDatabase
	}
	if err := ensureEmptyOrAtlasManaged(ctx, pool, true); err != nil {
		return err
	}
	if fresh || appliedVersion != previousVersion {
		fingerprint, err := postgresSchemaFingerprint(ctx, pool)
		if err != nil {
			return errors.New("compute PostgreSQL schema seal failed")
		}
		if _, err := pool.Exec(ctx, "INSERT INTO coordination.schema_state(singleton,format_id,fingerprint) VALUES(true,$1,$2) ON CONFLICT(singleton) DO UPDATE SET format_id=excluded.format_id,fingerprint=excluded.fingerprint", adapters.SchemaFormatID, fingerprint); err != nil {
			return errors.New("seal PostgreSQL schema failed")
		}
	}
	return verifyPostgresSchemaState(ctx, pool)
}

func validateMigrations() error {
	dir, err := adapters.LoadAtlasMigrationDir("history/postgres")
	if err != nil {
		return err
	}
	if err := migrate.Validate(dir); err != nil {
		return fmt.Errorf("validate Core Atlas migration directory: %w", err)
	}
	return nil
}

func ensureEmptyOrAtlasManaged(ctx context.Context, pool *pgxpool.Pool, currentInventory bool) error {
	var hasHistory bool
	if err := pool.QueryRow(ctx, `SELECT to_regclass('public.atlas_schema_revisions') IS NOT NULL`).Scan(&hasHistory); err != nil {
		return fmt.Errorf("inspect Atlas migration history: %w", err)
	}
	allowedSchemas := append([]string{"public"}, coreSchemas...)
	rows, err := pool.Query(ctx, `SELECT n.nspname,c.relname FROM pg_catalog.pg_class c
		JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
		WHERE n.nspname NOT IN ('pg_catalog','information_schema') AND n.nspname !~ '^pg_(toast|temp)'
		AND c.relkind IN ('r','p','v','m','f','S')`)
	if err != nil {
		return fmt.Errorf("inspect database relations before Atlas migration: %w", err)
	}
	var relations []string
	for rows.Next() {
		var schema, name string
		if err := rows.Scan(&schema, &name); err != nil {
			rows.Close()
			return err
		}
		if schema == "public" {
			if name != "atlas_schema_revisions" {
				rows.Close()
				return adapters.ErrDirtyDatabase
			}
		} else {
			relations = append(relations, schema+"."+name)
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()

	var userSchemas []string
	rows, err = pool.Query(ctx, `SELECT nspname FROM pg_catalog.pg_namespace
		WHERE nspname NOT IN ('public','pg_catalog','information_schema') AND nspname !~ '^pg_(toast|temp)'`)
	if err != nil {
		return fmt.Errorf("inspect database schemas before Atlas migration: %w", err)
	}
	for rows.Next() {
		var schema string
		if err := rows.Scan(&schema); err != nil {
			rows.Close()
			return err
		}
		if !containsString(allowedSchemas, schema) {
			rows.Close()
			return adapters.ErrDirtyDatabase
		}
		userSchemas = append(userSchemas, schema)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()

	// The managed revision-floor function is validated by the physical schema seal.
	// Before the first migration, even this function must not exist.
	var hasCustomObjects bool
	if err := pool.QueryRow(ctx, `SELECT EXISTS (
		SELECT 1 FROM pg_catalog.pg_type t JOIN pg_catalog.pg_namespace n ON n.oid=t.typnamespace
		WHERE n.nspname=ANY($1::text[]) AND t.typrelid=0 AND t.typtype IN ('d','e','r','m')
		UNION ALL
		SELECT 1 FROM pg_catalog.pg_proc p JOIN pg_catalog.pg_namespace n ON n.oid=p.pronamespace
		WHERE n.nspname=ANY($1::text[])
		AND NOT ($2 AND n.nspname='data' AND p.proname='ensure_revision_floor'
			AND p.prokind='f' AND pg_catalog.oidvectortypes(p.proargtypes)='bigint'))`, allowedSchemas, hasHistory).Scan(&hasCustomObjects); err != nil {
		return fmt.Errorf("inspect custom database objects before Atlas migration: %w", err)
	}
	if hasCustomObjects {
		return adapters.ErrDirtyDatabase
	}
	if hasHistory {
		var hasBaseline bool
		if err := pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM public.atlas_schema_revisions WHERE version=$1)`, adapters.BaselineVersion).Scan(&hasBaseline); err != nil {
			return fmt.Errorf("inspect Core Atlas baseline history: %w", err)
		}
		if !hasBaseline {
			return adapters.ErrDirtyDatabase
		}
		if currentInventory {
			if len(relations) != len(coreSchemaRelations) || len(userSchemas) != len(coreSchemas) {
				return adapters.ErrDirtyDatabase
			}
			for _, relation := range coreSchemaRelations {
				if !containsString(relations, relation) {
					return adapters.ErrDirtyDatabase
				}
			}
			for _, schema := range coreSchemas {
				if !containsString(userSchemas, schema) {
					return adapters.ErrDirtyDatabase
				}
			}
		}
		var transferring bool
		if err := pool.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM coordination.transfer_state)").Scan(&transferring); err != nil || transferring {
			return errors.New("Core database is quarantined for an incomplete offline transfer")
		}
	} else if len(relations) > 0 || len(userSchemas) > 0 {
		// Do not mutate partial schemas or a database that has been prepared for
		// the previous single-schema baseline.
		return adapters.ErrDirtyDatabase
	}
	return nil
}

func containsString(values []string, value string) bool {
	for _, candidate := range values {
		if candidate == value {
			return true
		}
	}
	return false
}

func atlasURLForSchema(databaseURL, schemaName string) (string, error) {
	parsed, err := url.Parse(databaseURL)
	if err != nil || (parsed.Scheme != "postgres" && parsed.Scheme != "postgresql") || parsed.Host == "" || parsed.Path == "" {
		return "", errors.New("Core Atlas migration requires a PostgreSQL URL")
	}
	if schemaName != "public" {
		return "", errors.New("Core Atlas revision history must be scoped to public")
	}
	query := parsed.Query()
	query.Set("search_path", schemaName)
	parsed.RawQuery = query.Encode()
	return parsed.String(), nil
}

func atlasErrorDetails(output string) string {
	detail := strings.TrimSpace(string(atlasURLPattern.ReplaceAll([]byte(output), []byte("postgres://[redacted]"))))
	detail = atlasPasswordPattern.ReplaceAllString(detail, "$1[redacted]")
	if len(detail) > 2048 {
		detail = detail[:2045]
		for !utf8.ValidString(detail) {
			detail = detail[:len(detail)-1]
		}
		detail += "..."
	}
	return detail
}
