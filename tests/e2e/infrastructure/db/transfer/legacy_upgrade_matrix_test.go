//go:build core_test_sources

package transfer

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"fmt"
	"github.com/Zubrium/core/v3/domain/files"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/domain/storage"
	pgadapter "github.com/Zubrium/core/v3/infrastructure/db/adapters/postgres"
	sqliteadapter "github.com/Zubrium/core/v3/infrastructure/db/adapters/sqlite"
)

func TestLegacyUpgradeMatrix(t *testing.T) {
	run := os.Getenv("TEST_CORE_TRANSFER_RUN_ID")
	atlas := os.Getenv("TEST_ATLAS_BINARY")
	if run == "" && os.Getenv("TEST_CORE_TRANSFER_REQUIRED") != "1" {
		t.Skip("disposable transfer services not configured")
	}
	if !regexp.MustCompile(`^[a-f0-9]{12,24}$`).MatchString(run) || atlas == "" {
		t.Fatal("explicit disposable run and Atlas required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()
	root := t.TempDir()
	if err := os.Chmod(root, 0700); err != nil {
		t.Fatal(err)
	}
	admins := map[string]OfflineEndpoint{}
	for _, d := range []string{"postgres", "mariadb"} {
		raw := os.Getenv("TEST_CORE_TRANSFER_" + strings.ToUpper(d) + "_URL")
		u, err := url.Parse(raw)
		if err != nil || u.User == nil || u.Scheme != d {
			t.Fatal("explicit disposable admin endpoints required")
		}
		host, _, err := net.SplitHostPort(u.Host)
		expected := "/postgres"
		if d == "mariadb" {
			expected = "/mysql"
		}
		if err != nil || (host != "localhost" && host != "127.0.0.1") || u.Path != expected {
			t.Fatal("only local disposable admin endpoints permitted")
		}
		admins[d] = OfflineEndpoint{Type: d, URL: raw}
	}
	types := []string{"sqlite", "postgres", "mariadb"}
	names := map[string]string{}
	for _, d := range types {
		names["src_"+d] = ""
		for _, to := range types {
			names["dst_"+d+"_"+to] = ""
			names["adopt_"+d+"_"+to] = ""
		}
	}
	for label := range names {
		d := strings.Split(label, "_")
		dialect := d[len(d)-1]
		if dialect == "sqlite" {
			names[label] = filepath.Join(root, label+".db")
		} else {
			names[label] = "zubrium_legacy_" + run + "_" + label
		}
	}
	t.Logf("preflight run=%s root=%s resources=%v", run, root, names)
	created := []struct{ dialect, name string }{}
	t.Cleanup(func() {
		for i := len(created) - 1; i >= 0; i-- {
			c := created[i]
			admin, err := openOffline(context.Background(), admins[c.dialect], false)
			if err != nil {
				t.Errorf("cleanup connect %s", c.name)
				continue
			}
			_, err = admin.sql.Exec("DROP DATABASE " + c.name)
			var count int
			if err == nil {
				q := "SELECT count(*) FROM pg_database WHERE datname=$1"
				if c.dialect == "mariadb" {
					q = "SELECT count(*) FROM information_schema.schemata WHERE schema_name=?"
				}
				err = admin.sql.QueryRow(q, c.name).Scan(&count)
			}
			admin.close()
			if err != nil || count != 0 {
				t.Errorf("cleanup verification %s failed", c.name)
			}
		}
	})
	provision := func(label, d string) OfflineEndpoint {
		t.Helper()
		if d == "sqlite" {
			return OfflineEndpoint{Type: d, Path: names[label]}
		}
		admin, err := openOffline(ctx, admins[d], false)
		if err != nil {
			t.Fatal(err)
		}
		suffix := ""
		if d == "mariadb" {
			suffix = " CHARACTER SET utf8mb4 COLLATE utf8mb4_bin"
		}
		_, err = admin.sql.ExecContext(ctx, "CREATE DATABASE "+names[label]+suffix)
		admin.close()
		if err != nil {
			t.Fatalf("create %s failed", label)
		}
		created = append(created, struct{ dialect, name string }{d, names[label]})
		u, _ := url.Parse(admins[d].URL)
		u.Path = "/" + names[label]
		return OfflineEndpoint{Type: d, URL: u.String()}
	}
	sources := map[string]OfflineEndpoint{}
	for _, d := range types {
		ep := provision("src_"+d, d)
		if err := makeLegacyFixture(ctx, ep, d); err != nil {
			t.Fatalf("fixture %s: %v", d, err)
		}
		sources[d] = ep
	}
	body := []byte("legacy fixture bytes")
	sum := sha256.Sum256(body)
	prepare := func(_ context.Context, m storage.ObjectMetadata) (storage.BlockManifest, error) {
		if string(m.SHA256) != string(sum[:]) || m.Size != int64(len(body)) {
			return storage.BlockManifest{}, fmt.Errorf("metadata mismatch")
		}
		h, _ := storage.NewBlockHasher(4, 100)
		_, err := h.Write(body)
		if err != nil {
			return storage.BlockManifest{}, err
		}
		return h.Finish()
	}
	for _, from := range types {
		for _, to := range types {
			t.Run(from+"-to-"+to, func(t *testing.T) {
				dst := provision("dst_"+from+"_"+to, to)
				atlasPath := atlas
				busy := time.Duration(0)
				if to == "sqlite" {
					atlasPath = ""
					busy = time.Second
				}
				if err := InitializeOfflineDestination(ctx, dst, atlasPath, time.Minute, busy, true); err != nil {
					t.Fatal(err)
				}
				plan, err := UpgradeLegacyDatabase(ctx, sources[from], dst, []string{"primary"}, files.Critical, prepare, true, true, nil)
				if err != nil {
					t.Fatalf("plan: %v", err)
				}
				actual, err := UpgradeLegacyDatabase(ctx, sources[from], dst, []string{"primary"}, files.Critical, prepare, false, true, nil)
				if err != nil {
					t.Fatalf("copy: %v", err)
				}
				if len(plan.Tables) != len(actual.Tables) {
					t.Fatal("table inventory mismatch")
				}
				for i := range plan.Tables {
					if plan.Tables[i] != actual.Tables[i] {
						t.Fatalf("table %s differs", plan.Tables[i].Table)
					}
				}
				if _, err = UpgradeLegacyDatabase(ctx, sources[from], dst, []string{"primary"}, files.Critical, prepare, false, true, nil); err == nil {
					t.Fatal("occupied destination accepted")
				}
			})
		}
	}
	// Reuse the sealed sources only after the ordinary matrix has finished.
	for _, from := range types {
		if err := addLegacyActiveWorkflow(ctx, sources[from]); err != nil {
			t.Fatalf("active fixture %s: %v", from, err)
		}
		for _, to := range types {
			t.Run("adopt-"+from+"-to-"+to, func(t *testing.T) {
				dst := provision("adopt_"+from+"_"+to, to)
				atlasPath, busy := atlas, time.Duration(0)
				if to == "sqlite" {
					atlasPath = ""
					busy = time.Second
				}
				if err := InitializeOfflineDestination(ctx, dst, atlasPath, time.Minute, busy, true); err != nil {
					t.Fatal(err)
				}
				adoption := &LegacyWorkflowAdoption{TargetFingerprint: strings.Repeat("c", 64), Operations: []LegacyOperationContract{{Class: "engine.test", Operation: "engine.test/run", Version: 1}}}
				plan, err := UpgradeLegacyDatabase(ctx, sources[from], dst, []string{"primary"}, files.Critical, prepare, false, true, adoption)
				if err != nil || plan.AdoptedWorkflows != 1 {
					t.Fatalf("adoption %+v %v", plan, err)
				}
				out, err := openOffline(ctx, dst, true)
				if err != nil {
					t.Fatal(err)
				}
				defer out.close()
				var state string
				var epoch, fence int64
				q := "SELECT state,config_epoch,fencing_token FROM " + transferName("coordination.tasks", to)
				if err = out.orm.Raw(q).Row().Scan(&state, &epoch, &fence); err != nil || state != "queued" || epoch != 2 || fence != 3 {
					t.Fatalf("task %s %d %d %v", state, epoch, fence, err)
				}
			})
		}
	}

}

func makeLegacyFixture(ctx context.Context, ep OfflineEndpoint, d string) error {
	var raw *sql.DB
	if d == "sqlite" {
		f, err := os.OpenFile(ep.Path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
		if err != nil {
			return err
		}
		f.Close()
		raw, err = sql.Open("sqlite", ep.Path)
		if err != nil {
			return err
		}
		defer raw.Close()
	} else {
		c, err := openOffline(ctx, ep, false)
		if err != nil {
			return err
		}
		defer c.close()
		raw = c.sql
	}
	sqlBytes, err := os.ReadFile("../../../tests/fixtures/core-v2.0.1/" + d + "_001_init.sql")
	if err != nil {
		return err
	}
	// Published v2 baselines contain no procedural bodies or semicolons in literals.
	for _, q := range strings.Split(string(sqlBytes), ";") {
		if strings.TrimSpace(q) == "" {
			continue
		}
		if _, err = raw.ExecContext(ctx, q); err != nil {
			return fmt.Errorf("apply baseline: %w", err)
		}
	}
	var seal string
	switch d {
	case "sqlite":
		tx, e := raw.BeginTx(ctx, nil)
		if e != nil {
			return e
		}
		seal, err = sqliteadapter.PhysicalSchemaFingerprint(ctx, tx)
		tx.Rollback()
		if err == nil {
			_, err = raw.ExecContext(ctx, "INSERT INTO core_schema_migrations(version,format_id,checksum,schema_fingerprint,applied_at,revision) VALUES('001',?,?,?,core_now(),'{}')", legacyFormat, legacyAtlas[d], seal)
		}
	case "postgres":
		tx, e := raw.BeginTx(ctx, nil)
		if e != nil {
			return e
		}
		if _, err = tx.ExecContext(ctx, "SET LOCAL search_path TO pg_catalog"); err != nil {
			tx.Rollback()
			return err
		}
		rows, e := tx.QueryContext(ctx, pgadapter.PostgresSchemaDefinitions)
		if e != nil {
			tx.Rollback()
			return e
		}
		seal, err = pgadapter.ReadPostgresSchemaFingerprint(rows)
		rows.Close()
		tx.Rollback()
		if err == nil {
			_, err = raw.ExecContext(ctx, "INSERT INTO coordination.schema_state VALUES(true,$1,$2)", legacyFormat, seal)
		}
		if err == nil {
			_, err = raw.ExecContext(ctx, "CREATE TABLE public.atlas_schema_revisions(version text,hash text)")
		}
		if err == nil {
			_, err = raw.ExecContext(ctx, "INSERT INTO public.atlas_schema_revisions VALUES('001',$1)", legacyAtlas[d])
		}
	case "mariadb":
		if _, err = raw.ExecContext(ctx, "CREATE TABLE atlas_schema_revisions(version varchar(255),hash varchar(255))"); err != nil {
			return err
		}
		if _, err = raw.ExecContext(ctx, "INSERT INTO atlas_schema_revisions VALUES('001',?)", legacyAtlas[d]); err != nil {
			return err
		}
		rows, e := raw.QueryContext(ctx, "SELECT table_name FROM information_schema.tables WHERE table_schema=DATABASE() AND table_type='BASE TABLE'")
		if e != nil {
			return e
		}
		var names []string
		for rows.Next() {
			var name string
			if e = rows.Scan(&name); e != nil {
				rows.Close()
				return e
			}
			names = append(names, name)
		}
		rows.Close()
		sort.Strings(names)
		h := sha256.New()
		for _, name := range names {
			if name == "atlas_schema_revisions" {
				continue
			}
			var table, ddl string
			if e = raw.QueryRowContext(ctx, "SHOW CREATE TABLE `"+name+"`").Scan(&table, &ddl); e != nil {
				return e
			}
			fmt.Fprintf(h, "%d:%s%d:%s", len(table), table, len(ddl), ddl)
		}
		seal = hex.EncodeToString(h.Sum(nil))
		_, err = raw.ExecContext(ctx, "INSERT INTO core_schema_state VALUES(1,?,?)", legacyFormat, seal)
	}
	if err != nil {
		return err
	}
	// Seed the same immutable object in every source after sealing.
	sum := sha256.Sum256([]byte("legacy fixture bytes"))
	q := "INSERT INTO " + transferName("files.objects", d) + "(id,object_key,metadata,content_type,size_bytes,sha256,revision,state,updated_at) VALUES(?,?,'{}','text/plain',20,?,1,'ready',"
	now := "CURRENT_TIMESTAMP"
	if d == "sqlite" {
		now = "core_now()"
	}
	if d == "postgres" {
		q = strings.ReplaceAll(q, "?", "%s")
		q = fmt.Sprintf(q, "$1::uuid", "$2::uuid", "$3")
		q += now + ")"
		_, err = raw.ExecContext(ctx, q, "10000000-0000-4000-8000-000000000001", "10000000-0000-4000-8000-000000000002", sum[:])
		return err
	}
	q += now + ")"
	_, err = raw.ExecContext(ctx, q, "10000000-0000-4000-8000-000000000001", "10000000-0000-4000-8000-000000000002", sum[:])
	return err
}

func addLegacyActiveWorkflow(ctx context.Context, ep OfflineEndpoint) error {
	c, err := openOffline(ctx, ep, false)
	if err != nil {
		return err
	}
	defer c.close()
	tx := c.orm.WithContext(ctx).Begin()
	if tx.Error != nil {
		return tx.Error
	}
	defer tx.Rollback()
	wf, task, owner := "10000000-0000-4000-8000-000000000001", "10000000-0000-4000-8000-000000000002", "10000000-0000-4000-8000-000000000003"
	now := time.Now().UTC().Truncate(time.Microsecond)
	var timestamp any = now
	if ep.Type == "sqlite" {
		timestamp = now.Format(time.RFC3339Nano)
	}
	statements := []struct {
		q    string
		args []any
	}{
		{"INSERT INTO " + transferName("coordination.runtime", ep.Type) + "(singleton,fingerprint,epoch) VALUES(true,?,1)", []any{strings.Repeat("a", 64)}},
		{"INSERT INTO " + transferName("coordination.workflows", ep.Type) + "(workflow_id,root_task_id,owner_class_id,idempotency_key,input_hash,config_epoch,state,created_at,updated_at) VALUES(?,?,'engine.test',?,?,1,'running',?,?)", []any{wf, task, strings.Repeat("b", 64), make([]byte, 32), timestamp, timestamp}},
		{"INSERT INTO " + transferName("coordination.tasks", ep.Type) + "(task_id,workflow_id,task_kind,task_class_id,operation_id,contract_version,payload,state,attempts,max_attempts,available_at,lease_owner,lease_until,fencing_token,config_epoch,created_at,updated_at) VALUES(?,?,'operation','engine.test','engine.test/run',1,?,'running',1,5,?,?,?,2,1,?,?)", []any{task, wf, "{}", timestamp, owner, timestamp, timestamp, timestamp}},
	}
	for _, s := range statements {
		if err = tx.Exec(s.q, s.args...).Error; err != nil {
			return err
		}
	}
	return tx.Commit().Error
}
