//go:build core_test_sources

package transfer

import (
	"context"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"ariga.io/atlas/sql/migrate"
	"github.com/Zubrium/core/v3/infrastructure/db/adapters"
	sqlite "github.com/Zubrium/core/v3/infrastructure/db/adapters/sqlite"
	"github.com/google/uuid"
)

func TestUploadReceiptIndexUpgradePreservesExistingData(t *testing.T) {
	original := adapters.MigrationFiles()
	defer adapters.SetTestMigrations(original)
	old := fstest.MapFS{}
	err := fs.WalkDir(original, ".", func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		if path == "history/sqlite/012_upload_object_lookup.sql" {
			return nil
		}
		b, err := fs.ReadFile(original, path)
		if err == nil {
			old[path] = &fstest.MapFile{Data: b}
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	dir := &migrate.MemDir{}
	entries, err := fs.ReadDir(old, "history/sqlite")
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if !strings.HasSuffix(entry.Name(), ".sql") {
			continue
		}
		b, err := fs.ReadFile(old, "history/sqlite/"+entry.Name())
		if err != nil {
			t.Fatal(err)
		}
		if err = dir.WriteFile(entry.Name(), b); err != nil {
			t.Fatal(err)
		}
	}
	sum, err := dir.Checksum()
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := sum.MarshalText()
	if err != nil {
		t.Fatal(err)
	}
	old["history/sqlite/atlas.sum"] = &fstest.MapFile{Data: encoded}
	adapters.SetTestMigrations(old)

	root := t.TempDir()
	if err := os.Chmod(root, 0700); err != nil {
		t.Fatal(err)
	}
	cfg := sqlite.SQLiteConfig{Path: filepath.Join(root, "upgrade.db"), MaxConnections: 2, BusyTimeout: 2 * time.Second}
	ctx := context.Background()
	db, err := sqlite.OpenSQLite(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	user, object, request := uuid.NewString(), uuid.NewString(), uuid.NewString()
	for _, q := range []struct {
		sql  string
		args []any
	}{
		{"INSERT INTO access_users(id,name) VALUES(?,?)", []any{user, "QA"}},
		{`INSERT INTO files_objects(id,object_key,metadata,content_type,size_bytes,file_class,state)
          VALUES(?,?,'{}','text/plain',0,'critical','pending')`, []any{object, uuid.NewString()}},
		{"INSERT INTO uploads_requests(user_id,request_key,request_hash,object_id,state) VALUES(?,?,?,?,'ready')", []any{user, request, make([]byte, 32), object}},
	} {
		if _, err := db.SQL.ExecContext(ctx, q.sql, q.args...); err != nil {
			db.Close()
			t.Fatal(err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	adapters.SetTestMigrations(original)
	for i := 0; i < 2; i++ {
		db, err = sqlite.OpenSQLite(ctx, cfg)
		if err != nil {
			t.Fatalf("upgrade or restart %d: %v", i, err)
		}
		var state, storedObject string
		err = db.SQL.QueryRowContext(ctx, "SELECT state,object_id FROM uploads_requests WHERE user_id=? AND request_key=?", user, request).Scan(&state, &storedObject)
		if err != nil || state != "ready" || storedObject != object {
			db.Close()
			t.Fatalf("receipt state=%q object=%q: %v", state, storedObject, err)
		}
		var count int
		err = db.SQL.QueryRowContext(ctx, "SELECT count(*) FROM sqlite_master WHERE type='index' AND name='requests_object_idx'").Scan(&count)
		if err != nil || count != 1 {
			db.Close()
			t.Fatalf("index count=%d: %v", count, err)
		}
		if err = db.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
