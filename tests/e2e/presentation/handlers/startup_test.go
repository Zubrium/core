//go:build core_test_sources

package handlers

import (
	"context"
	"github.com/Zubrium/core/v3/presentation/bootstrap"
	"github.com/Zubrium/core/v3/presentation/config"
)

func startTestRuntime(ctx context.Context, cfg config.RuntimeConfig) (*Runtime, string, error) {
	return bootstrap.Start(ctx, cfg, StartPrepared)
}
