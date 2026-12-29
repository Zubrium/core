package transfer

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"ariga.io/atlas/sql/migrate"
	"github.com/Zubrium/core/v3/domain/storage"
	"github.com/Zubrium/core/v3/infrastructure/db/adapters"
	mariaadapter "github.com/Zubrium/core/v3/infrastructure/db/adapters/mariadb"
	pgadapter "github.com/Zubrium/core/v3/infrastructure/db/adapters/postgres"
	sqliteadapter "github.com/Zubrium/core/v3/infrastructure/db/adapters/sqlite"
	"github.com/Zubrium/core/v3/infrastructure/storage/lock"
	mysqlDriver "github.com/go-sql-driver/mysql"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	mysqlgorm "gorm.io/driver/mysql"
	"gorm.io/driver/postgres"
	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// OfflineEndpoint identifies an explicitly selected Core database. Server URLs
// contain credentials and must never be included in reports.
type OfflineEndpoint struct {
	Type string `json:"type"`
	URL  string `json:"url,omitempty"`
	Path string `json:"path,omitempty"`
}

type TransferTableResult struct {
	Table    string `json:"table"`
	Rows     int64  `json:"rows"`
	Checksum string `json:"checksum"`
}
type TransferReport struct {
	DryRun bool                  `json:"dry_run"`
	Tables []TransferTableResult `json:"tables"`
}
type transferColumn struct{ name, kind string }
type transferTable struct {
	name    string
	columns []transferColumn
}

func transferDefinition(name, definition string) transferTable {
	t := transferTable{name: name}
	for _, field := range strings.Fields(definition) {
		p := strings.Split(field, ":")
		t.columns = append(t.columns, transferColumn{p[0], p[1]})
	}
	return t
}

// Order respects all foreign keys. Task parent links are restored after all
// tasks have been inserted, within the same transaction.
var transferTables = []transferTable{
	transferDefinition("access.users", "id:u name:s active:b can_manage_administrators:b access_epoch:i created_at:t"),
	transferDefinition("access.bootstrap", "singleton:b user_id:u"),
	transferDefinition("access.credentials", "id:u user_id:u secret_hash:x expires_at:t revoked_at:t created_at:t"),
	transferDefinition("access.sessions", "id:u credential_id:u token_hash:x created_at:t last_seen_at:t idle_expires_at:t absolute_expires_at:t revoked_at:t"),
	transferDefinition("access.groups", "group_key:s active:b"),
	transferDefinition("access.grants", "user_id:u group_key:s access_level:i"),
	transferDefinition("files.objects", "id:u object_key:u metadata:j content_type:s file_class:s size_bytes:i sha256:x revision:i state:s updated_at:t"),
	transferDefinition("files.memberships", "object_id:u group_key:s"),
	transferDefinition("files.block_manifests", "object_id:u block_bytes:i hashes:x"),
	transferDefinition("files.replica_targets", "object_id:u target_id:s confirmed:b generation:i"),
	transferDefinition("uploads.requests", "user_id:u request_key:u request_hash:x object_id:u state:s updated_at:t"),
	transferDefinition("uploads.staged", "id:u object_key:u user_id:u group_keys:a size_bytes:i sha256:x state:s updated_at:t"),
	transferDefinition("file_index.sets", "id:u namespace:s name:s management_group:s revision:i created_at:t updated_at:t"),
	transferDefinition("file_index.members", "set_id:u object_id:u"),
	transferDefinition("data.records", "engine_id:s namespace:s scope_type:s scope_id:s record_key:s payload:j payload_version:i index_data:j revision:i expires_at:t created_at:t updated_at:t"),
	transferDefinition("coordination.runtime", "singleton:b fingerprint:s epoch:i"),
	transferDefinition("coordination.instances", "instance_id:u config_epoch:i lease_until:t executor_classes:s"),
	transferDefinition("coordination.workflows", "workflow_id:u root_task_id:u owner_class_id:s idempotency_key:s input_hash:x config_epoch:i state:s result:j created_at:t updated_at:t expires_at:t cancel_requested:b pending_until:t termination_reason:s freshness_key:s freshness_version:i"),
	transferDefinition("coordination.tasks", "task_id:u workflow_id:u task_kind:s task_class_id:s operation_id:s contract_version:i parent_task_id:u emission_key:s payload:j result:j state:s attempts:i max_attempts:i available_at:t lease_owner:u lease_until:t fencing_token:i config_epoch:i error_code:s created_at:t updated_at:t is_cleanup:b"),
	transferDefinition("coordination.placements", "engine_id:s namespace:s generation:i manifest:s"),
	transferDefinition("coordination.partition_streams", "migration_id:s descriptor:s last_sequence:i applied_sequence:i copy_cursor:s copy_complete:i"),
	transferDefinition("coordination.partition_journal", "migration_id:s sequence:i change_data:s"),
	transferDefinition("coordination.partition_fences", "engine_id:s namespace:s partition_id:i generation:i state:s migration_id:s"),
	transferDefinition("coordination.partition_migrations", "migration_id:s descriptor:s phase:s"),
	transferDefinition("coordination.partition_claims", "engine_id:s namespace:s partition_id:i migration_id:s"),
	transferDefinition("coordination.admission_locks", "class_id:s"),
	transferDefinition("coordination.shards", "shard_id:s identity:s state:s"),
	transferDefinition("coordination.shard_audit", "event_id:s shard_id:s actor_id:s action:s at_us:i"),
	transferDefinition("coordination.shard_identity", "singleton:b shard_id:s identity:s"),
	transferDefinition("coordination.dependencies", "workflow_id:u task_id:u depends_on:u"),
}

func transferName(name, dialect string) string {
	if dialect != "postgres" {
		name = strings.Replace(name, ".", "_", 1)
	}
	return name
}

type offlineConnection struct {
	orm  *gorm.DB
	sql  *sql.DB
	lock *lock.Lock
}

func (c *offlineConnection) close() {
	if c.sql != nil {
		_ = c.sql.Close()
	}
	if c.lock != nil {
		_ = c.lock.Close()
	}
}

func openOffline(ctx context.Context, e OfflineEndpoint, source bool) (*offlineConnection, error) {
	var raw *sql.DB
	var dial gorm.Dialector
	c := &offlineConnection{}
	fail := func(err error) (*offlineConnection, error) { c.close(); return nil, err }
	switch e.Type {
	case "postgres":
		u, err := url.Parse(e.URL)
		if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") || u.Host == "" || u.User == nil || e.Path != "" {
			return fail(errors.New("invalid PostgreSQL endpoint"))
		}
		cfg, err := pgx.ParseConfig(e.URL)
		if err != nil {
			return fail(errors.New("invalid PostgreSQL endpoint"))
		}
		raw = stdlib.OpenDB(*cfg)
		dial = postgres.New(postgres.Config{Conn: raw})
	case "mariadb":
		cfg, err := mariaadapter.MariaURLConfig(e.URL)
		if err != nil || e.Path != "" {
			return fail(errors.New("invalid MariaDB endpoint"))
		}
		cfg.ParseTime, cfg.Loc = true, time.UTC
		cfg.Params = map[string]string{"time_zone": "'+00:00'", "sql_mode": "'STRICT_ALL_TABLES,NO_BACKSLASH_ESCAPES'"}
		connector, err := mysqlDriver.NewConnector(cfg)
		if err != nil {
			return fail(errors.New("invalid MariaDB endpoint"))
		}
		raw = sql.OpenDB(connector)
		dial = mysqlgorm.New(mysqlgorm.Config{Conn: raw, SkipInitializeWithVersion: true})
	case "sqlite":
		if e.URL != "" {
			return fail(errors.New("invalid SQLite endpoint"))
		}
		path, err := sqliteadapter.CanonicalDatabasePath(e.Path)
		if err != nil {
			return fail(err)
		}
		c.lock, err = lock.Acquire(path + ".website-engine.lock")
		if err != nil {
			return fail(errors.New("SQLite endpoint is in use"))
		}
		u := url.URL{Scheme: "file", Path: filepath.ToSlash(path)}
		q := url.Values{}
		if source {
			q.Set("mode", "ro")
		} else {
			q.Set("mode", "rw")
		}
		q.Add("_pragma", "foreign_keys(1)")
		q.Add("_pragma", "busy_timeout(5000)")
		u.RawQuery = q.Encode()
		raw, err = sql.Open("sqlite", u.String())
		if err != nil {
			return fail(errors.New("open SQLite endpoint failed"))
		}
		dial = sqlite.Dialector{Conn: raw}
	default:
		return fail(errors.New("unsupported database type"))
	}
	c.sql = raw
	raw.SetMaxOpenConns(2)
	if err := raw.PingContext(ctx); err != nil {
		return fail(errors.New("connect to offline endpoint failed"))
	}
	var err error
	c.orm, err = gorm.Open(dial, &gorm.Config{SkipDefaultTransaction: true, DisableAutomaticPing: true, Logger: logger.Discard})
	if err != nil {
		return fail(errors.New("initialize offline endpoint failed"))
	}
	return c, nil
}

// TransferOffline copies a current-format database into an initialized, empty current
// database. The operator must stop all writers and keep the destination away
// from runtime credentials until this operation finishes. A durable marker
// makes an interrupted destination fail Core's schema inventory checks.
func TransferOffline(ctx context.Context, source, destination OfflineEndpoint, dryRun, offlineConfirmed bool) (TransferReport, error) {
	report := TransferReport{DryRun: dryRun, Tables: []TransferTableResult{}}
	if ctx == nil || !offlineConfirmed || source.Type == destination.Type {
		return report, errors.New("distinct database types and explicit offline confirmation are required")
	}
	src, err := openOffline(ctx, source, true)
	if err != nil {
		return report, err
	}
	defer src.close()
	if err := verifyOfflineDestinationSeal(ctx, src.sql, source.Type); err != nil {
		return report, err
	}
	dst, err := openOffline(ctx, destination, false)
	if err != nil {
		return report, err
	}
	defer dst.close()
	st := src.orm.WithContext(ctx).Begin(&sql.TxOptions{Isolation: sql.LevelSerializable, ReadOnly: true})
	if st.Error != nil {
		return report, errors.New("start source snapshot failed")
	}
	defer st.Rollback()
	if err := verifyCurrentBaseline(st, source.Type); err != nil {
		return report, err
	}
	if err := verifyNoLiveInstances(st, source.Type); err != nil {
		return report, err
	}
	if err := verifyCurrentBaseline(dst.orm.WithContext(ctx), destination.Type); err != nil {
		return report, err
	}
	if err := verifyOfflineDestinationSeal(ctx, dst.sql, destination.Type); err != nil {
		return report, err
	}
	if err := verifyEmptyTarget(dst.orm.WithContext(ctx), destination.Type); err != nil {
		return report, err
	}
	high, err := transferHighWater(st, source.Type)
	if err != nil {
		return report, err
	}
	var maxRevision int64
	if err := st.Raw("SELECT COALESCE(MAX(revision),0) FROM " + transferName("data.records", source.Type)).Scan(&maxRevision).Error; err != nil || high < maxRevision {
		return report, errors.New("source revision allocator is behind stored records")
	}
	if !dryRun {
		if err := dst.orm.WithContext(ctx).Exec("INSERT INTO " + transferName("coordination.transfer_state", destination.Type) + " (singleton) VALUES (true)").Error; err != nil {
			return report, errors.New("create destination quarantine marker failed")
		}
	}
	var dt *gorm.DB
	if !dryRun {
		dt = dst.orm.WithContext(ctx).Begin(&sql.TxOptions{Isolation: sql.LevelSerializable})
		if dt.Error != nil {
			return report, errors.New("start destination transaction failed; destination quarantined")
		}
		defer dt.Rollback()
	}
	for _, table := range transferTables {
		stats, err := transferRows(st, dt, table, source.Type, destination.Type)
		if err != nil {
			return report, fmt.Errorf("transfer %s failed; destination remains quarantined if copying started", table.name)
		}
		report.Tables = append(report.Tables, stats)
	}
	if !dryRun {
		if err := restoreTaskParents(st, dt, source.Type, destination.Type); err != nil {
			return report, errors.New("restore task links failed; destination quarantined")
		}
		if err := setTransferHighWater(dt, destination.Type, high); err != nil {
			return report, errors.New("restore revision high-water mark failed; destination quarantined")
		}
		for i, table := range transferTables {
			check, err := transferRows(dt, nil, table, destination.Type, destination.Type)
			if err != nil || check.Rows != report.Tables[i].Rows || check.Checksum != report.Tables[i].Checksum {
				return report, fmt.Errorf("verification failed for %s; destination quarantined", table.name)
			}
		}
		if destination.Type == "sqlite" {
			var violations int64
			if err := dt.Raw("SELECT count(*) FROM pragma_foreign_key_check").Scan(&violations).Error; err != nil || violations != 0 {
				return report, errors.New("destination foreign key verification failed; destination quarantined")
			}
		}
		if err := dt.Commit().Error; err != nil {
			return report, errors.New("destination commit uncertain; destination quarantined")
		}
		if err := dst.orm.WithContext(ctx).Exec("DELETE FROM " + transferName("coordination.transfer_state", destination.Type) + " WHERE singleton=true").Error; err != nil {
			return report, errors.New("destination activation failed; inspect quarantine marker")
		}
	}
	return report, nil
}

// The transfer must never activate a destination whose physical schema has
// changed since Atlas initialized it. The same fingerprints are used at startup.
func verifyOfflineDestinationSeal(ctx context.Context, db *sql.DB, dialect string) error {
	if dialect == "mariadb" {
		conn, err := db.Conn(ctx)
		if err != nil {
			return adapters.ErrDirtyDatabase
		}
		defer conn.Close()
		tables, err := mariaadapter.MariaSchemaTables(ctx, conn)
		if err != nil {
			return adapters.ErrDirtyDatabase
		}
		return mariaadapter.VerifyMariaSchema(ctx, conn, tables)
	}
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return adapters.ErrDirtyDatabase
	}
	defer tx.Rollback()
	var stored, actual, format string
	switch dialect {
	case "sqlite":
		err = tx.QueryRowContext(ctx, "SELECT format_id,schema_fingerprint FROM core_schema_migrations WHERE version='001'").Scan(&format, &stored)
		if err == nil {
			actual, err = sqliteadapter.PhysicalSchemaFingerprint(ctx, tx)
		}
	case "postgres":
		if _, err = tx.ExecContext(ctx, "SET LOCAL search_path TO pg_catalog"); err != nil {
			return adapters.ErrDirtyDatabase
		}
		err = tx.QueryRowContext(ctx, "SELECT format_id,fingerprint FROM coordination.schema_state WHERE singleton=true").Scan(&format, &stored)
		if err == nil {
			var rows *sql.Rows
			rows, err = tx.QueryContext(ctx, pgadapter.PostgresSchemaDefinitions)
			if err == nil {
				actual, err = pgadapter.ReadPostgresSchemaFingerprint(rows)
				_ = rows.Close()
			}
		}
	default:
		return adapters.ErrDirtyDatabase
	}
	if err != nil || format != adapters.SchemaFormatID || stored == "" || stored != actual {
		return adapters.ErrDirtyDatabase
	}
	return nil
}

func verifyCurrentBaseline(db *gorm.DB, dialect string) error {
	history := "public.atlas_schema_revisions"
	if dialect == "sqlite" {
		history = "core_schema_migrations"
	}
	if dialect == "mariadb" {
		history = "atlas_schema_revisions"
	}
	column := "hash"
	if dialect == "sqlite" {
		column = "checksum"
	}
	dir, err := adapters.LoadAtlasMigrationDir("history/" + dialect)
	if err != nil || migrate.Validate(dir) != nil {
		return errors.New("read destination Atlas history failed")
	}
	files, err := dir.Files()
	if err != nil || len(files) == 0 {
		return errors.New("destination requires a nonempty Atlas history")
	}
	sums, err := dir.Checksum()
	if err != nil {
		return errors.New("read destination Atlas checksums failed")
	}
	var count int64
	if err := db.Raw("SELECT count(*) FROM " + history).Scan(&count).Error; err != nil || count != int64(len(files)) {
		return errors.New("destination must have the complete current Atlas history")
	}
	for _, file := range files {
		expected, err := sums.SumByName(file.Name())
		if err != nil {
			return errors.New("read destination Atlas checksum failed")
		}
		var hash string
		if err := db.Raw("SELECT "+column+" FROM "+history+" WHERE version=?", file.Version()).Scan(&hash).Error; err != nil ||
			strings.TrimPrefix(hash, "h1:") != strings.TrimPrefix(expected, "h1:") {
			return errors.New("destination Atlas checksum mismatch")
		}
	}
	var transferring int64
	if err := db.Raw("SELECT count(*) FROM " + transferName("coordination.transfer_state", dialect)).Scan(&transferring).Error; err != nil || transferring != 0 {
		return errors.New("destination is quarantined")
	}
	return verifyTransferInventory(db, dialect)
}

func verifyTransferInventory(db *gorm.DB, dialect string) error {
	var count int64
	var query string
	switch dialect {
	case "postgres":
		query = "SELECT count(*) FROM information_schema.tables WHERE table_schema NOT IN ('pg_catalog','information_schema') AND table_type='BASE TABLE'"
	case "sqlite":
		query = "SELECT count(*) FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
	case "mariadb":
		query = "SELECT count(*) FROM information_schema.tables WHERE table_schema=DATABASE() AND table_type='BASE TABLE'"
	default:
		return errors.New("unsupported database")
	}
	expected := int64(len(transferTables) + 1) // Atlas history
	expected++
	if dialect == "postgres" {
		expected++
	}
	if dialect != "postgres" {
		expected++
	}
	if dialect == "mariadb" {
		expected++
	}
	if err := db.Raw(query).Scan(&count).Error; err != nil || count != expected {
		return errors.New("database contains unknown or missing tables")
	}
	return nil
}

func verifyNoLiveInstances(db *gorm.DB, dialect string) error {
	table := transferName("coordination.instances", dialect)
	now := "CURRENT_TIMESTAMP"
	if dialect == "postgres" {
		now = "clock_timestamp()"
	}
	if dialect == "mariadb" {
		now = "UTC_TIMESTAMP(6)"
	}
	if dialect == "sqlite" {
		now = "core_now()"
	}
	var count int64
	if err := db.Raw("SELECT count(*) FROM " + table + " WHERE lease_until > " + now).Scan(&count).Error; err != nil || count != 0 {
		return errors.New("source has active coordinator leases or cannot be checked")
	}
	return nil
}

func verifyEmptyTarget(db *gorm.DB, dialect string) error {
	for _, table := range transferTables {
		var count int64
		if err := db.Raw("SELECT count(*) FROM " + transferName(table.name, dialect)).Scan(&count).Error; err != nil || count != 0 {
			return errors.New("destination must be initialized and empty")
		}
	}
	high, err := transferHighWater(db, dialect)
	if err != nil || high != 0 {
		return errors.New("destination revision allocator is not empty")
	}
	return nil
}

func transferHighWater(db *gorm.DB, dialect string) (int64, error) {
	name := transferName("data.revision_seq", dialect)
	query := "SELECT value FROM " + name + " WHERE singleton=1"
	if dialect == "postgres" {
		query = "SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM " + name
	}
	var high int64
	if err := db.Raw(query).Scan(&high).Error; err != nil || high < 0 {
		return 0, errors.New("read revision allocator failed")
	}
	return high, nil
}
func setTransferHighWater(db *gorm.DB, dialect string, high int64) error {
	if dialect == "postgres" {
		if high == 0 {
			return db.Exec("SELECT setval('data.revision_seq', 1, false)").Error
		}
		return db.Exec("SELECT setval('data.revision_seq', ?, true)", high).Error
	}
	return db.Exec("UPDATE data_revision_seq SET value=? WHERE singleton=1", high).Error
}

func transferSelect(table transferTable, dialect string) string {
	cols := make([]string, len(table.columns))
	for i, col := range table.columns {
		expr := col.name
		if dialect == "postgres" {
			switch col.kind {
			case "u", "j":
				expr += "::text"
			case "a":
				expr = "array_to_json(" + expr + ")::text"
			}
		}
		cols[i] = expr
	}
	return "SELECT " + strings.Join(cols, ",") + " FROM " + transferName(table.name, dialect)
}

func transferRows(src, dst *gorm.DB, table transferTable, from, to string) (TransferTableResult, error) {
	return transferRowsWithClass(src, dst, table, from, to, "")
}
func transferRowsWithClass(src, dst *gorm.DB, table transferTable, from, to string, legacyClass string) (TransferTableResult, error) {
	result := TransferTableResult{Table: table.name}
	rows, err := src.Raw(transferSelect(table, from)).Rows()
	if err != nil {
		return result, err
	}
	defer rows.Close()
	sum := make([]byte, sha256.Size)
	for rows.Next() {
		values := make([]any, len(table.columns))
		pointers := make([]any, len(values))
		for i := range values {
			pointers[i] = &values[i]
		}
		if err := rows.Scan(pointers...); err != nil {
			return result, err
		}
		canonical := make([]any, len(values))
		bound := make([]any, len(values))
		for i, col := range table.columns {
			canon, value, err := transferValue(col.kind, values[i], to)
			if err != nil {
				return result, err
			}
			canonical[i], bound[i] = canon, value
		}
		encoded, err := json.Marshal(canonical)
		if err != nil {
			return result, err
		}
		digest := sha256.Sum256(encoded)
		for i := range sum {
			sum[i] ^= digest[i]
		}
		result.Rows++
		if dst == nil {
			continue
		}
		cols, params := make([]string, len(values)), make([]string, len(values))
		for i, col := range table.columns {
			cols[i], params[i] = col.name, "?"
			if to == "postgres" {
				switch col.kind {
				case "u":
					params[i] = "?::uuid"
				case "j":
					params[i] = "?::jsonb"
				case "a":
					params[i] = "ARRAY(SELECT jsonb_array_elements_text(?::jsonb))"
				}
			}
			if table.name == "coordination.tasks" && (col.name == "parent_task_id" || col.name == "emission_key") {
				bound[i] = nil
			}
		}
		if table.name == "files.objects" && legacyClass != "" {
			cols = append(cols, "file_class")
			params = append(params, "?")
			bound = append(bound, legacyClass)
		}
		q := "INSERT INTO " + transferName(table.name, to) + " (" + strings.Join(cols, ",") + ") VALUES (" + strings.Join(params, ",") + ")"
		if err := dst.Exec(q, bound...).Error; err != nil {
			return result, err
		}
	}
	if err := rows.Err(); err != nil {
		return result, err
	}
	result.Checksum = fmt.Sprintf("%x", sum)
	return result, nil
}

func restoreTaskParents(src, dst *gorm.DB, from, to string) error {
	rows, err := src.Raw("SELECT task_id,parent_task_id,emission_key FROM " + transferName("coordination.tasks", from) + " WHERE parent_task_id IS NOT NULL").Rows()
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id, parent, emission string
		if err := rows.Scan(&id, &parent, &emission); err != nil {
			return err
		}
		q := "UPDATE " + transferName("coordination.tasks", to) + " SET parent_task_id=?,emission_key=? WHERE task_id=?"
		if err := dst.Exec(q, parent, emission, id).Error; err != nil {
			return err
		}
	}
	return rows.Err()
}

func transferValue(kind string, raw any, target string) (any, any, error) {
	if raw == nil {
		return nil, nil, nil
	}
	asText := func() string {
		switch v := raw.(type) {
		case []byte:
			return string(v)
		case string:
			return v
		default:
			return fmt.Sprint(v)
		}
	}
	switch kind {
	case "s":
		v := asText()
		return v, v, nil
	case "u":
		id, err := uuid.Parse(asText())
		if err != nil {
			return nil, nil, err
		}
		return id.String(), id.String(), nil
	case "b":
		v := asText()
		switch v {
		case "true", "1":
			return true, true, nil
		case "false", "0":
			return false, false, nil
		}
		return nil, nil, errors.New("invalid boolean")
	case "i":
		n, err := strconv.ParseInt(asText(), 10, 64)
		return n, n, err
	case "x":
		b, ok := raw.([]byte)
		if !ok {
			return nil, nil, errors.New("invalid binary")
		}
		return b, b, nil
	case "j", "a":
		dec := json.NewDecoder(strings.NewReader(asText()))
		dec.UseNumber()
		var v any
		if err := dec.Decode(&v); err != nil {
			return nil, nil, err
		}
		if kind == "a" {
			if _, ok := v.([]any); !ok {
				return nil, nil, errors.New("invalid array")
			}
		}
		b, err := json.Marshal(v)
		return string(b), string(b), err
	case "t":
		var t time.Time
		if v, ok := raw.(time.Time); ok {
			t = v
		} else {
			var err error
			t, err = time.Parse(time.RFC3339Nano, asText())
			if err != nil {
				return nil, nil, err
			}
		}
		t = t.UTC()
		canonical := t.Format(time.RFC3339Nano)
		if target == "sqlite" {
			return canonical, t.Format("2006-01-02T15:04:05.000000000Z"), nil
		}
		// Server databases store microseconds. Never silently discard precision.
		if t.Nanosecond()%1000 != 0 {
			return nil, nil, errors.New("timestamp precision unsupported by destination")
		}
		return canonical, t, nil
	}
	return nil, nil, errors.New("unknown column type")
}

// WalkOfflineObjects reads authoritative metadata from a consistent source
// snapshot. Non-ready objects must be reconciled before storage is moved.
func WalkOfflineObjects(ctx context.Context, source OfflineEndpoint, offlineConfirmed bool, visit func(storage.ObjectMetadata) error) error {
	if ctx == nil || visit == nil || !offlineConfirmed {
		return errors.New("offline confirmation is required")
	}
	src, err := openOffline(ctx, source, true)
	if err != nil {
		return err
	}
	defer src.close()
	if err := verifyOfflineDestinationSeal(ctx, src.sql, source.Type); err != nil {
		return err
	}
	tx := src.orm.WithContext(ctx).Begin(&sql.TxOptions{Isolation: sql.LevelSerializable, ReadOnly: true})
	if tx.Error != nil {
		return errors.New("start object inventory snapshot failed")
	}
	defer tx.Rollback()
	err = verifyCurrentBaseline(tx, source.Type)
	if err != nil {
		return err
	}
	if err = verifyNoLiveInstances(tx, source.Type); err != nil {
		return err
	}
	for _, table := range []string{"files.objects", "uploads.staged"} {
		name := transferName(table, source.Type)
		var count int64
		if err := tx.Raw("SELECT count(*) FROM " + name + " WHERE state<>'ready'").Scan(&count).Error; err != nil || count != 0 {
			return errors.New("reconcile non-ready objects before copying")
		}
		contentType := "content_type"
		if table == "uploads.staged" {
			contentType = "'application/octet-stream'"
		}
		rows, err := tx.Raw("SELECT object_key,size_bytes,sha256," + contentType + " FROM " + name).Rows()
		if err != nil {
			return errors.New("read object inventory failed")
		}
		for rows.Next() {
			var m storage.ObjectMetadata
			if err := rows.Scan(&m.Key, &m.Size, &m.SHA256, &m.ContentType); err != nil {
				rows.Close()
				return errors.New("invalid object inventory")
			}
			if err := visit(m); err != nil {
				rows.Close()
				return err
			}
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return errors.New("read object inventory failed")
		}
	}
	return nil
}
