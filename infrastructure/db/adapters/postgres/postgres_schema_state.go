package postgres

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"

	"github.com/Zubrium/core/v3/infrastructure/db/adapters"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const PostgresSchemaDefinitions = `WITH owned AS (
		SELECT c.oid,c.relname,c.relkind,c.relpersistence,c.relrowsecurity,c.relforcerowsecurity,c.reloptions,n.nspname
		FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
		WHERE n.nspname IN ('access','files','uploads','file_index','data','coordination')
	), definitions AS (
		SELECT 'relation' AS kind,nspname AS ns,relname AS name,
			concat_ws('|',relkind,relpersistence,relrowsecurity,relforcerowsecurity,reloptions::text) AS def
		FROM owned WHERE relkind IN ('r','p','S','v','m','f')
		UNION ALL
		SELECT 'column',o.nspname,o.relname||'.'||a.attname,
			concat_ws('|',a.attnum,format_type(a.atttypid,a.atttypmod),a.attnotnull,a.attidentity,a.attgenerated,
			coalesce(pg_get_expr(d.adbin,d.adrelid),''))
		FROM owned o JOIN pg_attribute a ON a.attrelid=o.oid AND a.attnum>0 AND NOT a.attisdropped
		LEFT JOIN pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum
		WHERE o.relkind IN ('r','p','v','m','f')
		UNION ALL
		SELECT 'constraint',o.nspname,o.relname||'.'||c.conname,pg_get_constraintdef(c.oid,true)
		FROM owned o JOIN pg_constraint c ON c.conrelid=o.oid
		UNION ALL
		SELECT 'index',o.nspname,o.relname||'.'||i.relname,pg_get_indexdef(i.oid)
		FROM owned o JOIN pg_index x ON x.indrelid=o.oid JOIN pg_class i ON i.oid=x.indexrelid
		UNION ALL
		SELECT 'trigger',o.nspname,o.relname||'.'||t.tgname,pg_get_triggerdef(t.oid,true)
		FROM owned o JOIN pg_trigger t ON t.tgrelid=o.oid WHERE NOT t.tgisinternal
		UNION ALL
		SELECT 'function',n.nspname,p.proname||'('||pg_get_function_identity_arguments(p.oid)||')',
			concat_ws('|',pg_get_functiondef(p.oid),pg_get_userbyid(p.proowner),coalesce(p.proacl::text,''))
		FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace
		WHERE n.nspname IN ('access','files','uploads','file_index','data','coordination') AND p.prokind='f'
		UNION ALL
		SELECT 'sequence',o.nspname,o.relname,
			concat_ws('|',s.seqtypid::regtype,s.seqstart,s.seqincrement,s.seqmax,s.seqmin,s.seqcache,s.seqcycle)
		FROM owned o JOIN pg_sequence s ON s.seqrelid=o.oid
	) SELECT kind,ns,name,def FROM definitions ORDER BY kind COLLATE "C",ns COLLATE "C",name COLLATE "C",def COLLATE "C"`

// postgresSchemaFingerprint covers the physical definitions owned by Core.
// The catalog search path is fixed so definitions are independent of the
// migration login's search path. Sequence values and application rows are excluded.
func postgresSchemaFingerprint(ctx context.Context, pool *pgxpool.Pool) (string, error) {
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return "", err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if _, err = tx.Exec(ctx, "SET LOCAL search_path TO pg_catalog"); err != nil {
		return "", err
	}
	rows, err := tx.Query(ctx, PostgresSchemaDefinitions)
	if err != nil {
		return "", err
	}
	fingerprint, err := ReadPostgresSchemaFingerprint(rows)
	rows.Close()
	if err != nil {
		return "", err
	}
	if err = tx.Commit(ctx); err != nil {
		return "", err
	}
	return fingerprint, nil
}

func ReadPostgresSchemaFingerprint(rows interface {
	Next() bool
	Scan(...any) error
	Err() error
}) (string, error) {
	hash := sha256.New()
	for rows.Next() {
		var kind, ns, name, def string
		if err := rows.Scan(&kind, &ns, &name, &def); err != nil {
			return "", err
		}
		fmt.Fprintf(hash, "%d:%s%d:%s%d:%s%d:%s", len(kind), kind, len(ns), ns, len(name), name, len(def), def)
	}
	if err := rows.Err(); err != nil {
		return "", err
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}

func verifyPostgresSchemaState(ctx context.Context, pool *pgxpool.Pool) error {
	var stored, format string
	if err := pool.QueryRow(ctx, "SELECT format_id,fingerprint FROM coordination.schema_state WHERE singleton=true").Scan(&format, &stored); err != nil {
		return errors.New("Core PostgreSQL schema seal is missing")
	}
	if format != adapters.SchemaFormatID {
		return adapters.ErrDirtyDatabase
	}
	actual, err := postgresSchemaFingerprint(ctx, pool)
	if err != nil || actual != stored {
		return errors.New("Core PostgreSQL physical schema differs from its migration seal")
	}
	return nil
}

// VerifySchemaSeal validates a prepared database without performing migrations.
func VerifySchemaSeal(ctx context.Context, pool *pgxpool.Pool) error {
	return verifyPostgresSchemaState(ctx, pool)
}
