//go:build core_load_harness && core_test_sources

package bench

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/Zubrium/core/v2/tests/load/fixture"
	"github.com/google/uuid"
)

func newFixture(b testing.TB) *fixture.Fixture {
	b.Helper()
	id := strings.ReplaceAll(uuid.NewString(), "-", "")[:16]
	b.Setenv("CORE_LOAD_CONFIRM", id)
	f, err := fixture.New(context.Background(), fixture.Options{RunID: id, Workspace: b.TempDir(), Backend: "sqlite-fs"})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		if err := f.Close(); err != nil {
			b.Error(err)
		}
	})
	return f
}

func TestFixtureOperationsAndRecovery(t *testing.T) {
	f := newFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	for _, op := range []string{"identity", "session", "authorization", "authorization-denied", "file-read", "file-write", "upload", "module-read", "module-cas", "cache-read", "workflow"} {
		t.Run(op, func(t *testing.T) {
			if err := f.Execute(ctx, op); err != nil {
				t.Fatal(err)
			}
		})
	}
	if count := f.Snapshot()["runtime_errors"].(int64); count != 0 {
		t.Fatalf("unexpected runtime errors: %v", f.Snapshot()["recent_errors"])
	}
	for _, fault := range []string{"sqlite-lock", "restart"} {
		t.Run(fault, func(t *testing.T) {
			if err := f.Fault(ctx, fault); err != nil {
				t.Fatal(err)
			}
		})
	}
	if err := f.Execute(ctx, "file-read"); err != nil {
		t.Fatal(err)
	}
	if err := f.Execute(ctx, "module-read"); err != nil {
		t.Fatal(err)
	}
	if err := f.Execute(ctx, "unknown"); err == nil {
		t.Fatal("unknown operation accepted")
	}
}

func TestMockS3OutageRecovers(t *testing.T) {
	id := strings.ReplaceAll(uuid.NewString(), "-", "")[:16]
	t.Setenv("CORE_LOAD_CONFIRM", id)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	f, err := fixture.New(ctx, fixture.Options{RunID: id, Workspace: t.TempDir(), Backend: "sqlite-s3mock", Faults: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := f.Close(); err != nil {
			t.Error(err)
		}
	}()
	if err := f.Fault(ctx, "s3-outage"); err != nil {
		t.Fatal(err)
	}
	if err := f.Execute(ctx, "file-read"); err != nil {
		t.Fatal(err)
	}
}

func BenchmarkCore(b *testing.B) {
	for _, op := range []string{"identity", "session", "authorization", "file-read", "file-write", "upload", "module-read", "module-cas", "cache-read", "workflow"} {
		b.Run(op, func(b *testing.B) {
			f := newFixture(b)
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
					err := f.Execute(ctx, op)
					cancel()
					if err != nil {
						b.Error(err)
						return
					}
				}
			})
		})
	}
}

func TestRestartSurvivesFaultRequestCancellation(t *testing.T) {
	f := newFixture(t)
	request, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	err := f.Fault(request, "restart")
	cancel()
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithTimeout(context.Background(), 10*time.Second)
	defer stop()
	for _, op := range []string{"module-read", "file-read", "file-write", "workflow"} {
		if err := f.Execute(ctx, op); err != nil {
			t.Fatalf("after restart %s: %v", op, err)
		}
	}
	if got := f.Snapshot()["coordinator_fatal"]; got != int64(0) {
		t.Fatalf("fatal events after restart: %v", got)
	}
}
