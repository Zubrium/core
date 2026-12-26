//go:build core_test_sources

package sqlite

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Zubrium/core/v2/infrastructure/db/repositories"
	"github.com/google/uuid"
)

func BenchmarkSQLiteCoordinatorClaimIdle(b *testing.B) {
	for _, history := range []int{0, 2000} {
		b.Run(fmt.Sprintf("history_%d", history), func(b *testing.B) {
			root := b.TempDir()
			if err := os.Chmod(root, 0700); err != nil {
				b.Fatal(err)
			}
			db, err := OpenSQLite(context.Background(), SQLiteConfig{Path: filepath.Join(root, "core.db"), MaxConnections: 4, BusyTimeout: time.Second})
			if err != nil {
				b.Fatal(err)
			}
			defer db.Close()
			store := repositories.CoordinatorStore{Pool: db.RelationalPool()}
			owner := uuid.New()
			epoch, err := store.RegisterInstance(context.Background(), owner, strings.Repeat("a", 64), time.Hour, time.Hour)
			if err != nil {
				b.Fatal(err)
			}
			tx, err := db.SQL.Begin()
			if err != nil {
				b.Fatal(err)
			}
			for i := 0; i < history; i++ {
				w, task := uuid.NewString(), uuid.NewString()
				if _, err := tx.Exec(`INSERT INTO coordination_workflows(workflow_id,root_task_id,owner_class_id,idempotency_key,input_hash,config_epoch,state,result)
					VALUES(?,?,'bench',?,?,?,'succeeded','{}')`, w, task, w, make([]byte, 32), epoch); err != nil {
					b.Fatal(err)
				}
				if _, err := tx.Exec(`INSERT INTO coordination_tasks(task_id,workflow_id,task_kind,task_class_id,operation_id,contract_version,payload,result,state,max_attempts,config_epoch)
					VALUES(?,?,'operation','bench','run',1,'{}','{}','succeeded',2,?)`, task, w, epoch); err != nil {
					b.Fatal(err)
				}
			}
			if err := tx.Commit(); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				tasks, err := store.Claim(context.Background(), owner, epoch, []string{"bench"}, 1, 4*time.Second, time.Hour)
				if err != nil || len(tasks) != 0 {
					b.Fatalf("claim = %v, %v", tasks, err)
				}
			}
		})
	}
}
