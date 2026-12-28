package coordinator

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	corecoord "github.com/Zubrium/core/v3/domain/coordination"
	"github.com/google/uuid"
)

const FileRepairTaskClass = "core.file-repair"
const FileRepairOperation = "core.files.repair"

type FileRepairer interface {
	Repair(context.Context, string) error
}

type FileRepairExecutor struct{ Store FileRepairer }

func (e FileRepairExecutor) Execute(ctx context.Context, task Task) (corecoord.TaskOutcome, error) {
	if isNilInterface(e.Store) || task.Operation == nil || task.Operation.ClassID != FileRepairTaskClass || task.Operation.ID != FileRepairOperation || task.Operation.Version != 1 {
		return corecoord.TaskOutcome{}, NewTaskFailure("invalid_file_repair", false)
	}
	var payload struct {
		ID string `json:"id"`
	}
	if json.Unmarshal(task.Payload, &payload) != nil {
		return corecoord.TaskOutcome{}, NewTaskFailure("invalid_file_repair", false)
	}
	id, err := uuid.Parse(payload.ID)
	if err != nil || id == uuid.Nil || id.String() != payload.ID {
		return corecoord.TaskOutcome{}, NewTaskFailure("invalid_file_repair", false)
	}
	if err = e.Store.Repair(ctx, payload.ID); err != nil {
		return corecoord.TaskOutcome{}, err
	}
	return corecoord.TaskOutcome{Result: json.RawMessage(`{"complete":true}`)}, nil
}

// ScheduleFileRepair is idempotent for each placement generation. A failed
// workflow can be retried after a configured cooling interval. Each execution
// still has the Coordinator's bounded attempt budget.
func ScheduleFileRepair(ctx context.Context, client *WorkflowClient, id string, generation int64, retryAfter time.Duration) error {
	if client == nil || generation < 1 || retryAfter <= 0 {
		return ErrInvalid
	}
	parsed, err := uuid.Parse(id)
	if err != nil || parsed == uuid.Nil || parsed.String() != id {
		return ErrInvalid
	}
	payload, _ := json.Marshal(struct {
		ID string `json:"id"`
	}{id})
	receipt, err := client.Start(ctx, WorkflowStartRequest{OperationID: FileRepairOperation, ContractVersion: 1, IdempotencyKey: "file-repair:" + id + ":" + strconv.FormatInt(generation, 10), Payload: payload})
	if err != nil || receipt.State != "failed" {
		return err
	}
	workflow, err := client.Get(ctx, receipt.WorkflowID)
	if err != nil {
		return err
	}
	if workflow.State != "failed" || time.Since(workflow.UpdatedAt) < retryAfter {
		return nil
	}
	control, ok := client.store.(WorkflowControlStore)
	if !ok {
		return ErrInvalid
	}
	err = control.RetryTask(ctx, client.instanceID, receipt.WorkflowID, receipt.RootTaskID, client.configEpoch)
	if errors.Is(err, corecoord.ErrTaskMissing) {
		current, readErr := client.Get(ctx, receipt.WorkflowID)
		if readErr == nil && current.State != "failed" {
			return nil
		}
	}
	return err
}
