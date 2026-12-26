//go:build core_test_sources

package transfer

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	sqliteadapter "github.com/Zubrium/core/v2/infrastructure/db/adapters/sqlite"
	"github.com/google/uuid"
	"gorm.io/gorm"
)

// TestOfflineTransferMatrix owns every database it creates. Server endpoints
// must be local disposable CI services, and existing databases are never reused.
func TestOfflineTransferMatrix(t *testing.T) {
	run := os.Getenv("TEST_CORE_TRANSFER_RUN_ID")
	atlas := os.Getenv("TEST_ATLAS_BINARY")
	if run == "" && os.Getenv("TEST_CORE_TRANSFER_REQUIRED") != "1" {
		t.Skip("disposable transfer services not configured")
	}
	if !regexp.MustCompile(`^[a-f0-9]{12,24}$`).MatchString(run) || atlas == "" {
		t.Fatal("explicit transfer run ID and Atlas required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()
	root := t.TempDir()
	if err := os.Chmod(root, 0700); err != nil {
		t.Fatal(err)
	}
	admins := map[string]OfflineEndpoint{}
	for _, dialect := range []string{"postgres", "mariadb"} {
		raw := os.Getenv("TEST_CORE_TRANSFER_" + strings.ToUpper(dialect) + "_URL")
		u, err := url.Parse(raw)
		if err != nil || u.User == nil || u.Host == "" {
			t.Fatal("explicit disposable server endpoints required")
		}
		host, _, err := net.SplitHostPort(u.Host)
		expected := "/postgres"
		if dialect == "mariadb" {
			expected = "/mysql"
		}
		if err != nil || (host != "127.0.0.1" && host != "localhost") || u.Path != expected || u.Scheme != dialect {
			t.Fatal("transfer endpoints must be local disposable administrative databases")
		}
		admins[dialect] = OfflineEndpoint{Type: dialect, URL: raw}
	}
	types := []string{"sqlite", "postgres", "mariadb"}
	labels := []string{"src_sqlite", "src_postgres", "src_mariadb"}
	for _, from := range types {
		for _, to := range types {
			if from != to {
				labels = append(labels, "copy_"+from+"_"+to, "stop_"+from+"_"+to)
			}
		}
	}
	names := map[string]string{}
	for _, label := range labels {
		dialect := strings.TrimPrefix(label, "src_")
		if strings.HasPrefix(label, "copy_") || strings.HasPrefix(label, "stop_") {
			parts := strings.Split(label, "_")
			dialect = parts[2]
		}
		if dialect == "sqlite" {
			names[label] = filepath.Join(root, label+".db")
		} else {
			names[label] = "zubrium_xfer_" + run + "_" + label
		}
	}
	t.Logf("preflight run=%s root=%s resources=%v", run, root, names)
	created := []struct{ dialect, name string }{}
	t.Cleanup(func() {
		for i := len(created) - 1; i >= 0; i-- {
			item := created[i]
			conn, err := openOffline(context.Background(), admins[item.dialect], false)
			if err != nil {
				t.Errorf("cleanup connect %s failed", item.name)
				continue
			}
			_, err = conn.sql.Exec("DROP DATABASE " + item.name)
			var count int
			if err == nil {
				query := "SELECT count(*) FROM pg_database WHERE datname=$1"
				if item.dialect == "mariadb" {
					query = "SELECT count(*) FROM information_schema.schemata WHERE schema_name=?"
				}
				err = conn.sql.QueryRow(query, item.name).Scan(&count)
			}
			conn.close()
			if err != nil || count != 0 {
				t.Errorf("cleanup verification %s failed", item.name)
			}
		}
	})
	provision := func(label, dialect string) OfflineEndpoint {
		t.Helper()
		if dialect == "sqlite" {
			ep := OfflineEndpoint{Type: dialect, Path: names[label]}
			if err := InitializeOfflineDestination(ctx, ep, "", time.Minute, 5*time.Second, true); err != nil {
				t.Fatalf("initialize %s: %v", label, err)
			}
			return ep
		}
		admin, err := openOffline(ctx, admins[dialect], false)
		if err != nil {
			t.Fatalf("connect %s admin failed", dialect)
		}
		suffix := ""
		if dialect == "mariadb" {
			suffix = " CHARACTER SET utf8mb4 COLLATE utf8mb4_bin"
		}
		_, err = admin.sql.ExecContext(ctx, "CREATE DATABASE "+names[label]+suffix)
		admin.close()
		if err != nil {
			t.Fatalf("create %s failed; existing databases are never reused", label)
		}
		created = append(created, struct{ dialect, name string }{dialect, names[label]})
		u, _ := url.Parse(admins[dialect].URL)
		u.Path = "/" + names[label]
		ep := OfflineEndpoint{Type: dialect, URL: u.String()}
		if err = InitializeOfflineDestination(ctx, ep, atlas, time.Minute, 0, true); err != nil {
			t.Fatalf("initialize %s failed", label)
		}
		return ep
	}
	sources := map[string]OfflineEndpoint{}
	fingerprints := map[string]TransferReport{}
	for _, dialect := range types {
		ep := provision("src_"+dialect, dialect)
		sources[dialect] = ep
		conn, err := openOffline(ctx, ep, false)
		if err != nil {
			t.Fatalf("open %s source failed", dialect)
		}
		err = seedTransferMatrix(ctx, conn.orm, dialect)
		conn.close()
		if err != nil {
			t.Fatalf("seed %s: %v", dialect, err)
		}
		fingerprints[dialect], err = fingerprintTransfer(ctx, ep)
		if err != nil {
			t.Fatalf("fingerprint %s: %v", dialect, err)
		}
	}
	for _, from := range types {
		for _, to := range types {
			if from == to {
				continue
			}
			t.Run(from+"-to-"+to, func(t *testing.T) {
				dst := provision("copy_"+from+"_"+to, to)
				plan, err := TransferOffline(ctx, sources[from], dst, true, true)
				if err != nil {
					t.Fatalf("dry run: %v", err)
				}
				copied, err := TransferOffline(ctx, sources[from], dst, false, true)
				if err != nil {
					t.Fatalf("copy: %v", err)
				}
				if !sameTransferTables(plan, copied) || !sameTransferTables(fingerprints[from], copied) {
					t.Fatal("copy report differs from source")
				}
				actual, err := fingerprintTransfer(ctx, dst)
				if err != nil || !sameTransferTables(fingerprints[from], actual) {
					t.Fatalf("destination verification failed: %v", err)
				}
				// A second copy must reject an occupied target.
				if _, err = TransferOffline(ctx, sources[from], dst, false, true); err == nil {
					t.Fatal("nonempty target accepted")
				}
				interrupted := provision("stop_"+from+"_"+to, to)
				observer, err := transferObserver(ctx, interrupted)
				if err != nil {
					t.Fatal("open destination observer failed")
				}
				defer observer.Close()
				copyCtx, stop := context.WithCancel(ctx)
				defer stop()
				seen := make(chan bool, 1)
				go func() {
					ticker := time.NewTicker(time.Millisecond)
					defer ticker.Stop()
					for {
						var n int
						if err := observer.QueryRowContext(copyCtx, "SELECT count(*) FROM "+transferName("coordination.transfer_state", to)).Scan(&n); err == nil && n == 1 {
							stop()
							seen <- true
							return
						}
						select {
						case <-copyCtx.Done():
							seen <- false
							return
						case <-ticker.C:
						}
					}
				}()
				_, err = TransferOffline(copyCtx, sources[from], interrupted, false, true)
				stop()
				observed := <-seen
				if !observed || err == nil {
					t.Fatalf("interruption not observed: marker=%v error=%v", observed, err)
				}
				var marker int
				if err = observer.QueryRowContext(ctx, "SELECT count(*) FROM "+transferName("coordination.transfer_state", to)).Scan(&marker); err != nil || marker != 1 {
					t.Fatal("interrupted destination not quarantined")
				}
				if _, err = TransferOffline(ctx, sources[from], interrupted, true, true); err == nil {
					t.Fatal("quarantined destination accepted")
				}
				original, err := fingerprintTransfer(ctx, sources[from])
				if err != nil || !sameTransferTables(fingerprints[from], original) {
					t.Fatal("source changed")
				}
			})
		}
	}
}

func transferObserver(ctx context.Context, ep OfflineEndpoint) (*sql.DB, error) {
	if ep.Type == "sqlite" {
		u := url.URL{Scheme: "file", Path: filepath.ToSlash(ep.Path), RawQuery: "mode=ro"}
		return sql.Open("sqlite", u.String())
	}
	conn, err := openOffline(ctx, ep, true)
	if err != nil {
		return nil, err
	}
	// The caller owns the SQL connection pool.
	return conn.sql, nil
}

func fingerprintTransfer(ctx context.Context, ep OfflineEndpoint) (TransferReport, error) {
	var r TransferReport
	conn, err := openOffline(ctx, ep, true)
	if err != nil {
		return r, err
	}
	defer conn.close()
	for _, table := range transferTables {
		row, err := transferRows(conn.orm.WithContext(ctx), nil, table, ep.Type, ep.Type)
		if err != nil {
			return r, err
		}
		r.Tables = append(r.Tables, row)
	}
	high, err := transferHighWater(conn.orm.WithContext(ctx), ep.Type)
	if err != nil || high != 1200 {
		return r, fmt.Errorf("unexpected revision high-water: %d", high)
	}
	return r, nil
}
func sameTransferTables(a, b TransferReport) bool {
	if len(a.Tables) != len(b.Tables) {
		return false
	}
	for i := range a.Tables {
		if a.Tables[i] != b.Tables[i] {
			return false
		}
	}
	return true
}

func seedTransferMatrix(ctx context.Context, orm *gorm.DB, dialect string) error {
	db := orm.WithContext(ctx)
	stamp := time.Date(2025, 1, 1, 0, 0, 0, 123456789, time.UTC)
	var ts any = stamp
	if dialect == "sqlite" {
		ts = sqliteadapter.FormatSQLiteTime(stamp)
	}
	jsonArg := "?"
	if dialect == "postgres" {
		jsonArg = "?::jsonb"
	}
	tx := db.Begin()
	if tx.Error != nil {
		return tx.Error
	}
	defer tx.Rollback()
	for i := 1; i <= 1200; i++ {
		q := "INSERT INTO " + transferName("data.records", dialect) + " (engine_id,namespace,scope_type,scope_id,record_key,payload,payload_version,index_data,revision,created_at,updated_at) VALUES (?,?,?,?,?," + jsonArg + ",1," + jsonArg + ",?,?,?)"
		if err := tx.Exec(q, "engine", "content", "page", "page-1", fmt.Sprintf("key-%04d", i), `{"value":1}`, `{}`, i, ts, ts).Error; err != nil {
			return err
		}
	}
	if err := setTransferHighWater(tx, dialect, 1200); err != nil {
		return err
	}
	wid, root, child := uuid.NewString(), uuid.NewString(), uuid.NewString()
	hash := sha256.Sum256([]byte("synthetic"))
	exec := func(q string, args ...any) error { return tx.Exec(q, args...).Error }
	if err := exec("INSERT INTO "+transferName("coordination.runtime", dialect)+" (singleton,fingerprint,epoch) VALUES (true,?,1)", strings.Repeat("a", 64)); err != nil {
		return err
	}
	if err := exec("INSERT INTO "+transferName("coordination.workflows", dialect)+" (workflow_id,root_task_id,owner_class_id,idempotency_key,input_hash,config_epoch,state,created_at,updated_at) VALUES (?,?,?,?,?,1,'queued',?,?)", wid, root, "worker.test", "request", hash[:], ts, ts); err != nil {
		return err
	}
	q := "INSERT INTO " + transferName("coordination.tasks", dialect) + " (task_id,workflow_id,task_kind,task_class_id,operation_id,contract_version,parent_task_id,emission_key,payload,state,attempts,max_attempts,available_at,fencing_token,config_epoch,created_at,updated_at) VALUES (?,?,?,?,?,1,?,?," + jsonArg + ",'queued',0,3,?,0,1,?,?)"
	if err := exec(q, root, wid, "operation", "worker.test", "run", nil, nil, `{}`, ts, ts, ts); err != nil {
		return err
	}
	if err := exec(q, child, wid, "operation", "worker.test", "run", root, "child", `{}`, ts, ts, ts); err != nil {
		return err
	}
	return tx.Commit().Error
}
