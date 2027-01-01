package coordinator

import (
	"context"
	"encoding/json"
	"regexp"
	"time"

	corecoord "github.com/Zubrium/core/v3/domain/coordination"
	"github.com/google/uuid"
)

var taskClassPattern = regexp.MustCompile(`^[a-z][a-z0-9.-]{0,63}$`)
var operationIDPattern = regexp.MustCompile(`^[a-z][a-z0-9._/-]{0,127}$`)

type WorkflowStore = corecoord.WorkflowRepository
type TaskResultStore = corecoord.TaskResultRepository

type WorkflowStartRequest struct {
	FreshnessKey     string
	FreshnessVersion int64
	OperationID      string
	ContractVersion  int
	IdempotencyKey   string
	Payload          json.RawMessage
	// AvailableAt delays the root operation until this UTC instant. Zero starts immediately.
	AvailableAt time.Time
}

type WorkflowReceipt struct {
	WorkflowID uuid.UUID
	RootTaskID uuid.UUID
	State      string
	Created    bool
}

type WorkflowClientConfig struct {
	Admission   corecoord.AdmissionPolicy
	Store       WorkflowStore
	TaskClass   string
	TaskClasses []string
	InstanceID  uuid.UUID
	ConfigEpoch int64
	MaxAttempts int
	Retention   time.Duration
}

// WorkflowClient is scoped at construction to one registered component. It
// cannot submit work under another engine identity or an undeclared operation.
type WorkflowClient struct {
	admission   corecoord.AdmissionPolicy
	store       WorkflowStore
	results     TaskResultStore
	status      corecoord.WorkflowStatusRepository
	state       corecoord.WorkflowStateRepository
	changes     *workflowWake
	taskClass   string
	instanceID  uuid.UUID
	configEpoch int64
	maxAttempts int
	retention   time.Duration
	wake        *taskWake
}

func NewWorkflowClient(config WorkflowClientConfig) (*WorkflowClient, error) {
	if !config.Admission.ConfigValid() || isNilInterface(config.Store) || !taskClassPattern.MatchString(config.TaskClass) || !containsTaskClass(config.TaskClasses, config.TaskClass) ||
		config.InstanceID == uuid.Nil || config.ConfigEpoch <= 0 || config.MaxAttempts < 1 || config.MaxAttempts > 100 ||
		config.Retention <= 0 || config.Retention > 365*24*time.Hour {
		return nil, ErrInvalid
	}
	// The result read is a separate port. Deriving it from the same Core store
	// keeps existing WorkflowRepository implementations unchanged.
	results, _ := config.Store.(TaskResultStore)
	status, _ := config.Store.(corecoord.WorkflowStatusRepository)
	state, _ := config.Store.(corecoord.WorkflowStateRepository)
	return &WorkflowClient{admission: config.Admission, store: config.Store, results: results, status: status, state: state, taskClass: config.TaskClass,
		instanceID: config.InstanceID, configEpoch: config.ConfigEpoch, maxAttempts: config.MaxAttempts,
		retention: config.Retention}, nil
}

func (c *WorkflowClient) Start(ctx context.Context, request WorkflowStartRequest) (WorkflowReceipt, error) {
	if c != nil && c.taskClass == PartitionTaskClass {
		return WorkflowReceipt{}, ErrInvalid
	}
	return c.start(ctx, request, nil)
}

func (c *WorkflowClient) start(ctx context.Context, request WorkflowStartRequest, partition *corecoord.PartitionAdmission) (WorkflowReceipt, error) {
	if c == nil || isNilInterface(c.store) || ctx == nil || request.ContractVersion < 1 || request.ContractVersion > 1<<16 ||
		!operationIDPattern.MatchString(request.OperationID) || (c.admission.Freshness.Mode == corecoord.Deduplicate && request.IdempotencyKey != "") ||
		(c.admission.Freshness.Mode != corecoord.Deduplicate && !validCoordinatorIdempotencyKey(request.IdempotencyKey)) ||
		!validWorkflowPayload(request.Payload) || !corecoord.ValidScheduleTime(request.AvailableAt) {
		return WorkflowReceipt{}, ErrInvalid
	}
	if !c.admission.Valid(request.AvailableAt) || !corecoord.ValidFreshnessRequest(c.admission.Freshness, request.FreshnessKey, request.FreshnessVersion) {
		return WorkflowReceipt{}, ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return WorkflowReceipt{}, err
	}
	workflowID, err := uuid.NewRandom()
	if err != nil {
		return WorkflowReceipt{}, err
	}
	rootID, err := uuid.NewRandom()
	if err != nil {
		return WorkflowReceipt{}, err
	}
	inputHash := corecoord.WorkflowFreshnessHash(request.OperationID, request.ContractVersion, request.Payload, request.AvailableAt, request.FreshnessKey, request.FreshnessVersion)
	if c.admission.Freshness.Mode == corecoord.Deduplicate {
		request.IdempotencyKey = corecoord.DeduplicatedRequestKey(inputHash)
	}
	workflow, created, err := c.store.StartWorkflow(ctx, corecoord.WorkflowRequest{
		Partition: partition,
		Admission: c.admission, FreshnessKey: request.FreshnessKey, FreshnessVersion: request.FreshnessVersion, ID: workflowID, Owner: c.instanceID, OwnerClassID: c.taskClass, IdempotencyKey: request.IdempotencyKey,
		InputHash: inputHash[:], ConfigEpoch: c.configEpoch, Retention: c.retention,
		Root: corecoord.TaskRequest{ID: rootID, WorkflowID: workflowID, Kind: corecoord.TaskKindOperation,
			Operation: &corecoord.OperationRef{ClassID: c.taskClass, ID: request.OperationID,
				Version: request.ContractVersion}, Payload: append(json.RawMessage(nil), request.Payload...),
			MaxAttempts: c.maxAttempts, AvailableAt: request.AvailableAt.UTC()},
	})
	if err != nil {
		return WorkflowReceipt{}, err
	}
	if workflow.ID == uuid.Nil || workflow.RootTaskID == uuid.Nil || workflow.OwnerClassID != c.taskClass {
		return WorkflowReceipt{}, ErrInvalid
	}
	if created && c.wake != nil {
		c.wake.notify()
	}
	if created && c.changes != nil {
		c.changes.notify(workflow.ID)
	}
	return WorkflowReceipt{WorkflowID: workflow.ID, RootTaskID: workflow.RootTaskID, State: workflow.State, Created: created}, nil
}

func (c *WorkflowClient) Get(ctx context.Context, id uuid.UUID) (corecoord.Workflow, error) {
	if c == nil || isNilInterface(c.store) || ctx == nil || id == uuid.Nil {
		return corecoord.Workflow{}, ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return corecoord.Workflow{}, err
	}
	return c.store.GetWorkflow(ctx, c.taskClass, c.instanceID, c.configEpoch, id)
}

// GetTaskResult reads one durable task result for a workflow owned by this
// client's statically registered component, instance and config epoch. The
// caller supplies only workflow and task IDs; no owner or operation identity
// can be passed in. Administrative WorkflowControl deliberately has no such
// method.
func (c *WorkflowClient) GetTaskResult(ctx context.Context, workflowID, taskID uuid.UUID) (corecoord.TaskResult, error) {
	if c == nil || isNilInterface(c.store) || isNilInterface(c.results) || ctx == nil || workflowID == uuid.Nil || taskID == uuid.Nil {
		return corecoord.TaskResult{}, ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return corecoord.TaskResult{}, err
	}
	result, err := c.results.GetTaskResult(ctx, c.taskClass, c.instanceID, c.configEpoch, workflowID, taskID)
	if err != nil {
		return corecoord.TaskResult{}, err
	}
	if len(result.Result) > MaxTaskResultBytes {
		return corecoord.TaskResult{}, ErrLimit
	}
	return result, nil
}

func (c *WorkflowClient) Cancel(ctx context.Context, id uuid.UUID) error {
	if c == nil || isNilInterface(c.store) || ctx == nil || id == uuid.Nil {
		return ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	err := c.store.CancelWorkflow(ctx, c.taskClass, c.instanceID, c.configEpoch, id, c.retention)
	if err == nil && c.changes != nil {
		c.changes.notify(id)
	}
	return err
}

// Status reads only the authoritative workflow state. It never loads results
// or task graphs and applies the same owner check as Get.
func (c *WorkflowClient) Status(ctx context.Context, id uuid.UUID) (corecoord.WorkflowStatus, error) {
	if c == nil || isNilInterface(c.status) || ctx == nil || id == uuid.Nil {
		return corecoord.WorkflowStatus{}, ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return corecoord.WorkflowStatus{}, err
	}
	return c.status.GetWorkflowStatus(ctx, c.taskClass, c.instanceID, c.configEpoch, id)
}

func terminalWorkflowState(state string) bool {
	return state == "succeeded" || state == "failed" || state == "cancelled"
}

// Wait returns the terminal status or the context/storage error. Polling is
// required even with local notifications because another process can commit.
func (c *WorkflowClient) Wait(ctx context.Context, id uuid.UUID, poll time.Duration) (corecoord.WorkflowStatus, error) {
	if poll <= 0 || poll > time.Hour {
		return corecoord.WorkflowStatus{}, ErrInvalid
	}
	var entry *workflowWakeEntry
	if c != nil && c.changes != nil && id != uuid.Nil {
		var release func()
		entry, release = c.changes.acquire(id)
		defer release()
	}
	for {
		var wake <-chan struct{}
		if entry != nil {
			wake = c.changes.current(entry)
		}
		if c == nil || isNilInterface(c.state) || ctx == nil || id == uuid.Nil {
			return corecoord.WorkflowStatus{}, ErrInvalid
		}
		state, err := c.state.GetWorkflowState(ctx, c.taskClass, c.instanceID, c.configEpoch, id)
		if err != nil {
			return corecoord.WorkflowStatus{}, err
		}
		if terminalWorkflowState(state) {
			return c.Status(ctx, id)
		}
		if !waitForTask(ctx, wake, poll) {
			return corecoord.WorkflowStatus{}, ctx.Err()
		}
	}
}

// Subscription reports committed status changes. A slow consumer receives the
// newest observed state; mandatory delivery requires Durable Events.
type WorkflowSubscription struct {
	Status corecoord.WorkflowStatus
	Err    error
}

func (c *WorkflowClient) Subscribe(ctx context.Context, id uuid.UUID, poll time.Duration) (<-chan WorkflowSubscription, error) {
	if poll <= 0 || poll > time.Hour {
		return nil, ErrInvalid
	}
	var entry *workflowWakeEntry
	release := func() {}
	if c != nil && c.changes != nil && id != uuid.Nil {
		entry, release = c.changes.acquire(id)
	}
	first, err := c.Status(ctx, id)
	if err != nil {
		release()
		return nil, err
	}
	ch := make(chan WorkflowSubscription, 1)
	ch <- WorkflowSubscription{Status: first}
	go func() {
		defer release()
		defer close(ch)
		previous := first
		for !terminalWorkflowState(previous.State) {
			var wake <-chan struct{}
			if entry != nil {
				wake = c.changes.current(entry)
			}
			current, err := c.Status(ctx, id)
			if err != nil {
				if ctx.Err() == nil {
					select {
					case ch <- WorkflowSubscription{Err: err}:
					case <-ctx.Done():
					}
				}
				return
			}
			if current.State != previous.State || !current.UpdatedAt.Equal(previous.UpdatedAt) {
				// Replace a pending observation without blocking the poller.
				select {
				case <-ch:
				default:
				}
				select {
				case ch <- WorkflowSubscription{Status: current}:
				case <-ctx.Done():
					return
				}
				previous = current
			}
			if terminalWorkflowState(previous.State) || !waitForTask(ctx, wake, poll) {
				return
			}
		}
	}()
	return ch, nil
}

func (c *WorkflowClient) taskAddresses(ctx context.Context, workflow, parent uuid.UUID) (corecoord.TaskAddressRepository, error) {
	if c == nil || ctx == nil || workflow == uuid.Nil || parent == uuid.Nil {
		return nil, ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	addresses, ok := c.store.(corecoord.TaskAddressRepository)
	if !ok || isNilInterface(addresses) {
		return nil, ErrInvalid
	}
	return addresses, nil
}

// ResolveTaskID does not enumerate the graph or read task payloads.
func (c *WorkflowClient) ResolveTaskID(ctx context.Context, workflow, parent uuid.UUID, emission string) (uuid.UUID, error) {
	addresses, err := c.taskAddresses(ctx, workflow, parent)
	if err != nil {
		return uuid.Nil, err
	}
	if !validCoordinatorIdempotencyKey(emission) {
		return uuid.Nil, ErrInvalid
	}
	return addresses.ResolveTaskID(ctx, c.taskClass, c.instanceID, c.configEpoch, workflow, parent, emission)
}

// ChildTaskIDs returns the durable emission receipt after the parent commits.
// Uncommitted and foreign parents are indistinguishable from missing tasks.
func (c *WorkflowClient) ChildTaskIDs(ctx context.Context, workflow, parent uuid.UUID) (map[string]uuid.UUID, error) {
	addresses, err := c.taskAddresses(ctx, workflow, parent)
	if err != nil {
		return nil, err
	}
	return addresses.ChildTaskIDs(ctx, c.taskClass, c.instanceID, c.configEpoch, workflow, parent)
}
