//go:build core_test_sources

package coordinator

import (
	"encoding/json"
	"testing"

	corecoord "github.com/Zubrium/core/v3/domain/coordination"
)

func TestPartitionContinuationValidation(t *testing.T) {
	op := &corecoord.OperationRef{ClassID: corecoord.PartitionTaskClass, ID: corecoord.PartitionOperation, Version: 1}
	task := Task{Kind: corecoord.TaskKindOperation, Operation: op}
	if !validTaskOutcomeForTask(task, corecoord.TaskOutcome{Continue: true}, 0) {
		t.Fatal("valid continuation rejected")
	}
	for _, outcome := range []corecoord.TaskOutcome{
		{Continue: true, Result: json.RawMessage(`{}`)},
		{Continue: true, Children: []corecoord.TaskChild{{}}},
	} {
		if validTaskOutcomeForTask(task, outcome, 1) {
			t.Fatal("continuation accepted with result or children")
		}
	}
	for _, invalid := range []Task{
		{Kind: corecoord.TaskKindJoin, Operation: op},
		{Kind: corecoord.TaskKindOperation, Operation: nil},
		{Kind: corecoord.TaskKindOperation, Operation: op, Cleanup: true},
		{Kind: corecoord.TaskKindOperation, Operation: &corecoord.OperationRef{ClassID: "engine.other", ID: corecoord.PartitionOperation, Version: 1}},
		{Kind: corecoord.TaskKindOperation, Operation: &corecoord.OperationRef{ClassID: corecoord.PartitionTaskClass, ID: "other", Version: 1}},
		{Kind: corecoord.TaskKindOperation, Operation: &corecoord.OperationRef{ClassID: corecoord.PartitionTaskClass, ID: corecoord.PartitionOperation, Version: 2}},
	} {
		if validTaskOutcomeForTask(invalid, corecoord.TaskOutcome{Continue: true}, 1) {
			t.Fatalf("invalid task accepted: %+v", invalid)
		}
	}
	if validTaskOutcomeForTask(task, corecoord.TaskOutcome{Continue: true}, -1) {
		t.Fatal("invalid child limit accepted")
	}
}
