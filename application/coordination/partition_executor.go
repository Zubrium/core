package coordinator

import (
	"bytes"
	"context"
	"encoding/json"
	"io"

	corecoord "github.com/Zubrium/core/v3/domain/coordination"
	"github.com/Zubrium/core/v3/domain/topology"
)

const PartitionTaskClass = corecoord.PartitionTaskClass
const PartitionOperation = corecoord.PartitionOperation

// StartPartition is reserved for the Core sharding capability and the planner.
// Only the migration descriptor reaches the executor.
func StartPartition(ctx context.Context, c *WorkflowClient, m topology.Migration, key, actor string, attached bool) (WorkflowReceipt, error) {
	if c == nil || c.taskClass != PartitionTaskClass || !m.Valid() || m.Phase != topology.Copying || actor == "" {
		return WorkflowReceipt{}, ErrInvalid
	}
	payload, err := json.Marshal(m)
	if err != nil {
		return WorkflowReceipt{}, err
	}
	return c.start(ctx, WorkflowStartRequest{OperationID: PartitionOperation, ContractVersion: 1, IdempotencyKey: key, Payload: payload},
		&corecoord.PartitionAdmission{Actor: actor, Attached: attached})
}

type MigrationRegistrar interface {
	MigrationDecisions
	Create(context.Context, topology.Migration) error
}

// PartitionExecutor emits durable continuations after a bounded number of
// steps. Repeated execution uses the same migration ID and durable cursors.
type PartitionExecutor struct {
	Workflow                  PartitionMigration
	Registrar                 MigrationRegistrar
	StepsPerTask, MaxAttempts int
}

func (e PartitionExecutor) Execute(ctx context.Context, task Task) (corecoord.TaskOutcome, error) {
	if task.Operation == nil || task.Operation.ClassID != PartitionTaskClass || task.Operation.ID != PartitionOperation || task.Operation.Version != 1 || e.StepsPerTask < 1 || e.MaxAttempts < 1 || e.MaxAttempts > 100 || isNilInterface(e.Registrar) {
		return corecoord.TaskOutcome{}, NewTaskFailure("invalid_partition_task", false)
	}
	var m topology.Migration
	dec := json.NewDecoder(bytes.NewReader(task.Payload))
	dec.DisallowUnknownFields()
	if dec.Decode(&m) != nil || dec.Decode(new(any)) != io.EOF || !m.Valid() || m.Phase != topology.Copying {
		return corecoord.TaskOutcome{}, NewTaskFailure("invalid_partition_task", false)
	}
	stored, err := e.Registrar.Load(ctx, m.ID)
	if err != nil {
		if err = e.Registrar.Create(ctx, m); err != nil {
			stored, err = e.Registrar.Load(ctx, m.ID)
			if err != nil {
				return corecoord.TaskOutcome{}, err
			}
		} else {
			stored = m
		}
	}
	stored.Phase = topology.Copying
	if stored != m {
		return corecoord.TaskOutcome{}, NewTaskFailure("partition_identity_conflict", false)
	}
	for i := 0; i < e.StepsPerTask; i++ {
		done, err := e.Workflow.Step(ctx, m.ID)
		if err != nil {
			return corecoord.TaskOutcome{}, err
		}
		if done {
			return corecoord.TaskOutcome{Result: json.RawMessage(`{"complete":true}`)}, nil
		}
	}
	return corecoord.TaskOutcome{Result: json.RawMessage(`{"complete":false}`), Children: []corecoord.TaskChild{{
		Kind: corecoord.TaskKindOperation, Operation: &corecoord.OperationRef{ClassID: PartitionTaskClass, ID: PartitionOperation, Version: 1},
		EmissionKey: "continue", Payload: append(json.RawMessage(nil), task.Payload...), MaxAttempts: e.MaxAttempts,
	}}}, nil
}
