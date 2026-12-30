//go:build core_test_sources

package bootstrap

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/Zubrium/core/v3/infrastructure/db/repositories"
)

func TestShardSyncIsolatesFailures(t *testing.T) {
	offline, denied := errors.New("offline"), errors.New("denied")
	var visited []string
	err := syncShardRecords(t.Context(), []repositories.ShardRecord{
		{ID: "offline"}, {ID: "healthy"}, {ID: "denied"}, {ID: "another"},
	}, func(_ context.Context, r repositories.ShardRecord) error {
		visited = append(visited, r.ID)
		switch r.ID {
		case "offline":
			return offline
		case "denied":
			return denied
		}
		return nil
	})
	if strings.Join(visited, ",") != "offline,healthy,denied,another" ||
		!errors.Is(err, offline) || !errors.Is(err, denied) ||
		!strings.Contains(err.Error(), "offline") || !strings.Contains(err.Error(), "denied") {
		t.Fatalf("visited=%v error=%v", visited, err)
	}
}

func TestShardSyncStopsOnCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	failure := errors.New("offline")
	count := 0
	err := syncShardRecords(ctx, []repositories.ShardRecord{{ID: "first"}, {ID: "second"}},
		func(_ context.Context, _ repositories.ShardRecord) error {
			count++
			cancel()
			return failure
		})
	if count != 1 || !errors.Is(err, context.Canceled) || !errors.Is(err, failure) {
		t.Fatalf("count=%d error=%v", count, err)
	}
}
