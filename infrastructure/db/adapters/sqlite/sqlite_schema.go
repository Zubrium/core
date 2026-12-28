package sqlite

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"sort"
	"time"

	atlasmigrate "ariga.io/atlas/sql/migrate"
	atlassqlite "ariga.io/atlas/sql/sqlite"
	"github.com/Zubrium/core/v3/infrastructure/db/adapters"
)

var expectedTables = []string{
	"access_users", "access_bootstrap", "access_credentials", "access_sessions", "access_groups", "access_grants",
	"files_objects", "files_memberships", "files_block_manifests", "files_replica_targets", "uploads_requests", "uploads_staged", "file_index_sets", "file_index_members",
	"data_revision_seq", "data_records", "coordination_runtime", "coordination_instances", "coordination_workflows", "coordination_tasks", "coordination_dependencies", "coordination_placements", "coordination_partition_streams", "coordination_partition_journal", "coordination_partition_fences", "coordination_partition_migrations", "coordination_partition_claims", "coordination_admission_locks", "coordination_shards", "coordination_shard_audit", "coordination_shard_identity",
	"coordination_transfer_state",
}

// The Atlas executor runs the embedded history inside one SQLite transaction.
// Revision writes are buffered until the migration creates the history table.
type storedRevision struct {
	*atlasmigrate.Revision
	Type uint `json:"Type"`
}

type atlasRevisions struct {
	revisions map[string]*atlasmigrate.Revision
}

func (*atlasRevisions) Ident() *atlasmigrate.TableIdent {
	return &atlasmigrate.TableIdent{Name: "core_schema_migrations"}
}
func (r *atlasRevisions) ReadRevisions(context.Context) ([]*atlasmigrate.Revision, error) {
	keys := make([]string, 0, len(r.revisions))
	for key := range r.revisions {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	result := make([]*atlasmigrate.Revision, 0, len(keys))
	for _, key := range keys {
		result = append(result, r.revisions[key])
	}
	return result, nil
}
func (r *atlasRevisions) ReadRevision(_ context.Context, version string) (*atlasmigrate.Revision, error) {
	if revision, ok := r.revisions[version]; ok {
		return revision, nil
	}
	return nil, atlasmigrate.ErrRevisionNotExist
}
func (r *atlasRevisions) WriteRevision(_ context.Context, revision *atlasmigrate.Revision) error {
	r.revisions[revision.Version] = revision
	return nil
}
func (r *atlasRevisions) DeleteRevision(_ context.Context, version string) error {
	delete(r.revisions, version)
	return nil
}

func sqliteAtlasDir() (atlasmigrate.Dir, error) {
	assets := adapters.MigrationFiles()
	entries, err := fs.ReadDir(assets, "history/sqlite")
	if err != nil {
		return nil, err
	}
	dir := &atlasmigrate.MemDir{}
	for _, entry := range entries {
		contents, err := fs.ReadFile(assets, "history/sqlite/"+entry.Name())
		if err != nil {
			return nil, err
		}
		if err := dir.WriteFile(entry.Name(), contents); err != nil {
			return nil, err
		}
	}
	if err := atlasmigrate.Validate(dir); err != nil {
		return nil, fmt.Errorf("validate SQLite Atlas history: %w", err)
	}
	return dir, nil
}

// verifyExistingSQLiteFormat never applies DDL or changes database settings.
func verifyExistingSQLiteFormat(ctx context.Context, path string, busy time.Duration) error {
	u, err := url.Parse(sqliteDSN(path, busy))
	if err != nil {
		return adapters.ErrDirtyDatabase
	}
	q := u.Query()
	q.Set("mode", "ro")
	q.Del("_txlock")
	u.RawQuery = q.Encode()
	db, err := sql.Open("sqlite", u.String())
	if err != nil {
		return adapters.ErrDirtyDatabase
	}
	defer db.Close()
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return adapters.ErrDirtyDatabase
	}
	defer tx.Rollback()
	rows, err := tx.QueryContext(ctx, "SELECT version,format_id,checksum,schema_fingerprint FROM core_schema_migrations ORDER BY version")
	if err != nil {
		return adapters.ErrDirtyDatabase
	}
	var fingerprint string
	count := 0
	for rows.Next() {
		var version, format, checksum, seal string
		if err := rows.Scan(&version, &format, &checksum, &seal); err != nil || format != adapters.SchemaFormatID || !adapters.ValidAtlasRevision("sqlite", version, checksum) || (count > 0 && seal != fingerprint) {
			_ = rows.Close()
			return adapters.ErrDirtyDatabase
		}
		fingerprint = seal
		count++
	}
	err = rows.Err()
	_ = rows.Close()
	if err != nil || count == 0 {
		return adapters.ErrDirtyDatabase
	}
	actual, err := PhysicalSchemaFingerprint(ctx, tx)
	if err != nil || actual != fingerprint {
		return adapters.ErrDirtyDatabase
	}
	return nil
}

func migrateSQLite(ctx context.Context, db *sql.DB, allowCreate bool) error {
	dir, err := sqliteAtlasDir()
	if err != nil {
		return err
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	var hasHistory int
	if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM sqlite_master WHERE type='table' AND name='core_schema_migrations'`).Scan(&hasHistory); err != nil {
		return err
	}
	revisions := &atlasRevisions{revisions: make(map[string]*atlasmigrate.Revision)}
	files, err := dir.Files()
	if err != nil {
		return err
	}
	sums, err := dir.Checksum()
	if err != nil {
		return err
	}
	if hasHistory != 0 {
		rows, err := tx.QueryContext(ctx, `SELECT version,format_id,checksum,schema_fingerprint,revision FROM core_schema_migrations ORDER BY version`)
		if err != nil {
			return errors.New("SQLite Atlas history has an unsupported format")
		}
		var fingerprint string
		for rows.Next() {
			var version, format, checksum, encoded string
			if err := rows.Scan(&version, &format, &checksum, &fingerprint, &encoded); err != nil {
				rows.Close()
				return err
			}
			if format != adapters.SchemaFormatID {
				rows.Close()
				return adapters.ErrDirtyDatabase
			}
			revision := &atlasmigrate.Revision{}
			stored := storedRevision{Revision: revision}
			if err := json.Unmarshal([]byte(encoded), &stored); err != nil || revision.Version != version || revision.Applied != revision.Total || revision.Total == 0 || stored.Type != uint(atlasmigrate.RevisionTypeExecute) {
				rows.Close()
				return errors.New("SQLite Atlas revision is invalid")
			}
			found := false
			for _, file := range files {
				if file.Version() != version {
					continue
				}
				sum, err := sums.SumByName(file.Name())
				if err != nil || sum != checksum {
					rows.Close()
					return errors.New("SQLite Atlas checksum is unsupported")
				}
				found = true
				break
			}
			if !found {
				rows.Close()
				return errors.New("SQLite Atlas version is unsupported")
			}
			revision.Hash = checksum
			revision.Type = atlasmigrate.RevisionType(stored.Type)
			revisions.revisions[version] = revision
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return err
		}
		if err := rows.Close(); err != nil {
			return err
		}
		if len(revisions.revisions) == 0 {
			return errors.New("SQLite Atlas history is empty")
		}
		actual, err := PhysicalSchemaFingerprint(ctx, tx)
		if err != nil {
			return err
		}
		if actual != fingerprint {
			return errors.New("SQLite physical schema differs from its migration record")
		}
	}
	driver, err := atlassqlite.Open(tx)
	if err != nil {
		return err
	}
	executor, err := atlasmigrate.NewExecutor(driver, dir, revisions)
	if err != nil {
		return err
	}
	pending, err := executor.Pending(ctx)
	switch {
	case errors.Is(err, atlasmigrate.ErrNoPendingFiles):
	case err != nil:
		return fmt.Errorf("inspect SQLite Atlas migrations: %w", err)
	case !allowCreate:
		return errors.New("SQLite Atlas migrations are pending")
	case len(pending) > 0:
		if err := executor.ExecuteN(ctx, 0); err != nil {
			return fmt.Errorf("apply SQLite Atlas migrations: %w", err)
		}
	}
	if err := verifyTables(ctx, tx); err != nil {
		return err
	}
	var transferring int
	if err := tx.QueryRowContext(ctx, "SELECT count(*) FROM coordination_transfer_state").Scan(&transferring); err != nil || transferring != 0 {
		return errors.New("Core database is quarantined for an incomplete offline transfer")
	}
	var sequenceValue, highestRevision int64
	if err := tx.QueryRowContext(ctx, `SELECT sequence.value,COALESCE(max(records.revision),0)
  FROM data_revision_seq sequence LEFT JOIN data_records records ON true
  WHERE sequence.singleton=1 GROUP BY sequence.value`).Scan(&sequenceValue, &highestRevision); err != nil || sequenceValue < highestRevision {
		return errors.New("SQLite module data revision sequence is missing or behind stored records")
	}
	if len(pending) > 0 {
		fingerprint, err := PhysicalSchemaFingerprint(ctx, tx)
		if err != nil {
			return err
		}
		all, _ := revisions.ReadRevisions(ctx)
		for _, revision := range all {
			encoded, err := json.Marshal(storedRevision{Revision: revision, Type: uint(revision.Type)})
			if err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, `INSERT INTO core_schema_migrations(version,format_id,checksum,schema_fingerprint,applied_at,revision)
    VALUES(?,?,?,?,core_now(),?) ON CONFLICT(version) DO UPDATE SET checksum=excluded.checksum,
    schema_fingerprint=excluded.schema_fingerprint,applied_at=excluded.applied_at,revision=excluded.revision`,
				revision.Version, adapters.SchemaFormatID, revision.Hash, fingerprint, string(encoded)); err != nil {
				return err
			}
		}
	}
	return tx.Commit()
}

func PhysicalSchemaFingerprint(ctx context.Context, tx *sql.Tx) (string, error) {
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
