//go:build core_test_sources

package repositories

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	sqlite "github.com/Zubrium/core/v3/infrastructure/db/adapters/sqlite"
	"github.com/google/uuid"
)

func TestSQLiteUploadReceiptDeletionUsesIndex(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	db, err := sqlite.OpenSQLite(ctx, sqlite.SQLiteConfig{
		Path: filepath.Join(dir, "receipts.db"), MaxConnections: 4, BusyTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	}()

	tx, err := db.SQL.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	user, object, request := uuid.NewString(), uuid.NewString(), uuid.NewString()
	if _, err = tx.ExecContext(ctx, "INSERT INTO access_users(id,name) VALUES(?,?)", user, "QA"); err != nil {
		t.Fatal(err)
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO files_objects(id,object_key,metadata,content_type,size_bytes,file_class,state)
        VALUES(?,?,'{}','text/plain',0,'critical','pending')`, object, uuid.NewString()); err != nil {
		t.Fatal(err)
	}
	stmt, err := tx.PrepareContext(ctx, `INSERT INTO uploads_requests(user_id,request_key,request_hash,object_id,state)
        VALUES(?,?,?,?,?)`)
	if err != nil {
		t.Fatal(err)
	}
	hash := make([]byte, 32)
	for i := 0; i < 10000; i++ {
		if _, err = stmt.ExecContext(ctx, user, uuid.NewString(), hash, nil, "deleted"); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = stmt.ExecContext(ctx, user, request, hash, object, "ready"); err != nil {
		t.Fatal(err)
	}
	if err = stmt.Close(); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}

	const update = "UPDATE uploads_requests SET state='deleted',object_id=NULL WHERE object_id=?"
	rows, err := db.SQL.QueryContext(ctx, "EXPLAIN QUERY PLAN "+update, object)
	if err != nil {
		t.Fatal(err)
	}
	var plan []string
	for rows.Next() {
		var id, parent, unused int
		var detail string
		if err = rows.Scan(&id, &parent, &unused, &detail); err != nil {
			rows.Close()
			t.Fatal(err)
		}
		plan = append(plan, detail)
	}
	if err = rows.Err(); err != nil {
		rows.Close()
		t.Fatal(err)
	}
	rows.Close()
	if text := strings.Join(plan, "; "); !strings.Contains(text, "SEARCH uploads_requests USING") || !strings.Contains(text, "requests_object_idx") {
		t.Fatalf("receipt lookup must use object index: %s", text)
	}
	result, err := db.SQL.ExecContext(ctx, update, object)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := result.RowsAffected(); err != nil || n != 1 {
		t.Fatalf("updated %d receipts: %v", n, err)
	}
	var state string
	if err = db.SQL.QueryRowContext(ctx, "SELECT state FROM uploads_requests WHERE user_id=? AND request_key=?", user, request).Scan(&state); err != nil || state != "deleted" {
		t.Fatalf("retained receipt state=%q: %v", state, err)
	}
}
