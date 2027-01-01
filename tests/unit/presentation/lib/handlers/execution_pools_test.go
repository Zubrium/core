//go:build core_test_sources

package handlers

import (
	"context"
	"testing"

	appcoord "github.com/Zubrium/core/v3/application/coordination"
	"github.com/Zubrium/core/v3/domain/coordination"
	"github.com/Zubrium/core/v3/presentation/lib/config"
)

func TestExecutionProfilesSelectIndependentPools(t *testing.T) {
	executor := appcoord.OperationExecutorFunc(func(context.Context, appcoord.Task) (coordination.TaskOutcome, error) {
		return coordination.TaskOutcome{}, nil
	})
	pools := []appcoord.TaskPoolConfig{{ClassID: "engine.work", Enabled: true, Executor: executor}, {ClassID: appcoord.PartitionTaskClass, Enabled: true, Executor: executor}, {ClassID: appcoord.FileRepairTaskClass, Enabled: true, Executor: executor}}
	for _, tc := range []struct {
		profile config.ExecutionProfile
		want    [3]bool
	}{
		{config.Full, [3]bool{true, true, true}}, {config.Gateway, [3]bool{}},
		{config.Worker, [3]bool{true, false, false}}, {config.Maintenance, [3]bool{false, true, true}},
	} {
		got := executionPools(tc.profile, pools)
		for i, p := range got {
			if p.Enabled != tc.want[i] || (p.Executor != nil) != tc.want[i] {
				t.Fatalf("%s pool %s: %+v", tc.profile, p.ClassID, p)
			}
		}
	}
	for _, p := range pools {
		if !p.Enabled || p.Executor == nil {
			t.Fatal("input pools mutated")
		}
	}
	if err := (config.RuntimeConfig{}).Validate(); err == nil {
		t.Fatal("missing execution profile accepted")
	}
}
