// Package coordination defines the storage-neutral coordinator vocabulary.
package coordination

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	"github.com/google/uuid"
)

var (
	ErrConflict          = errors.New("coordinator state conflict")
	ErrStoreDisconnected = errors.New("coordination storage disconnected")
	ErrStoreBusy         = errors.New("coordination storage temporarily busy")
	ErrLeaseLost         = errors.New("coordinator lease lost")
	ErrConfigDiff        = errors.New("coordinator configuration differs from active instances")
	ErrTaskMissing       = errors.New("coordinator task not found")
	ErrTaskNotOwned      = errors.New("coordinator task lease is not owned")
	ErrStale             = errors.New("coordinator fencing token is stale")
	ErrInvalid           = errors.New("invalid coordinator operation")
	ErrLimit             = errors.New("coordinator workflow limit exceeded")
)

// Compatibility names retained for the stable Core task-control API while
// its persistence contract is represented by workflows and tasks.
var (
	ErrCoordinatorConflict   = ErrConflict
	ErrCoordinatorLeaseLost  = ErrLeaseLost
	ErrCoordinatorConfigDiff = ErrConfigDiff
	ErrCoordinatorStale      = ErrStale
	ErrCoordinatorInvalid    = ErrInvalid
)

// Repository ports are part of the coordination domain. Application services
// compose these narrow interfaces; infrastructure implements them without
// becoming visible to engines or other Core packages.
type InstanceRepository interface {
	RegisterInstance(context.Context, uuid.UUID, string, time.Duration, time.Duration) (int64, error)
	RenewInstance(context.Context, uuid.UUID, int64, time.Duration) error
	ReleaseInstance(context.Context, uuid.UUID, int64) error
}

type TaskRepository interface {
	Claim(context.Context, uuid.UUID, int64, []string, int, time.Duration, time.Duration) ([]Task, error)
	Extend(context.Context, uuid.UUID, uuid.UUID, int64, int64, time.Duration) error
	Complete(context.Context, uuid.UUID, uuid.UUID, int64, int64, int, int, time.Duration, TaskOutcome) error
	Fail(context.Context, uuid.UUID, uuid.UUID, int64, int64, string, bool, time.Duration, time.Duration) error
}

type WorkflowControlRepository interface {
	ListWorkflows(context.Context, WorkflowListRequest) (WorkflowPage, error)
	GetWorkflowDetail(context.Context, uuid.UUID, int64, uuid.UUID, int, *TaskCursor) (WorkflowDetail, error)
	RetryTask(context.Context, uuid.UUID, uuid.UUID, uuid.UUID, int64) error
}

// WorkflowStatus is the bounded polling view. Results and task graphs are
// retrieved separately through owner-scoped capabilities.
type WorkflowProgress struct{ Total, Completed int }
type WorkflowStatus struct {
	Outcome   string
	Cleanup   string
	Progress  WorkflowProgress
	ID        uuid.UUID
	State     string
	UpdatedAt time.Time
}

type WorkflowStateRepository interface {
	GetWorkflowState(context.Context, string, uuid.UUID, int64, uuid.UUID) (string, error)
}

type WorkflowStatusRepository interface {
	GetWorkflowStatus(context.Context, string, uuid.UUID, int64, uuid.UUID) (WorkflowStatus, error)
}

type WorkflowRepository interface {
	StartWorkflow(context.Context, WorkflowRequest) (Workflow, bool, error)
	GetWorkflow(context.Context, string, uuid.UUID, int64, uuid.UUID) (Workflow, error)
	CancelWorkflow(context.Context, string, uuid.UUID, int64, uuid.UUID, time.Duration) error
}

// TaskResult is a bounded, engine-neutral view of one durable task result.
// It carries no input payload, scheduling metadata or administrative fields.
type TaskResult struct {
	TaskID     uuid.UUID
	WorkflowID uuid.UUID
	Operation  *OperationRef
	State      string
	Result     json.RawMessage
	ErrorCode  string
}

// TaskResultRepository is a narrow read port for the owner of a workflow. It is
// deliberately separate from WorkflowRepository and WorkflowControlRepository:
// task results are not part of the administrative task graph.
type TaskResultRepository interface {
	GetTaskResult(context.Context, string, uuid.UUID, int64, uuid.UUID, uuid.UUID) (TaskResult, error)
}

type TaskKind string

const (
	TaskKindOperation TaskKind = "operation"
	TaskKindJoin      TaskKind = "join"
)

// OperationRef is a generic, profile-bound operation identity. ClassID is an
// opaque scheduler scope and is never interpreted as a product module kind.
type OperationRef struct {
	ClassID string
	ID      string
	Version int
}

// Task is the durable unit in a workflow. An operation task is dispatched by
// the outer composition; a join task is completed by Core after dependencies succeed.
type Task struct {
	Cleanup        bool
	ID             uuid.UUID
	WorkflowID     uuid.UUID
	Kind           TaskKind
	Operation      *OperationRef
	ParentTaskID   uuid.UUID
	EmissionKey    string
	IdempotencyKey string
	Payload        json.RawMessage
	State          string
	Attempts       int
	MaxAttempts    int
	AvailableAt    time.Time
	LeaseOwner     uuid.UUID
	LeaseUntil     *time.Time
	FencingToken   int64
	ConfigEpoch    int64
	Result         json.RawMessage
	ErrorCode      string
	CreatedAt      time.Time
	UpdatedAt      time.Time
}

// TaskRequest is either a workflow root or a child emitted by a successful
// task. Dependencies are references within the same workflow.
type TaskRequest struct {
	ID                 uuid.UUID
	WorkflowID         uuid.UUID
	Kind               TaskKind
	Operation          *OperationRef
	ParentTaskID       uuid.UUID
	EmissionKey        string
	Payload            json.RawMessage
	MaxAttempts        int
	AvailableAt        time.Time
	DependsOn          []uuid.UUID
	DependsOnEmissions []string
}

const PartitionTaskClass = "core.partition"
const PartitionOperation = "core.partition.migrate"

// PartitionAdmission is trusted metadata for a new migration. It is not part
// of the task payload or the idempotency hash. A retry can recover a receipt
// after a pool was detached, without authorizing a new move to that pool.
type PartitionAdmission struct {
	Actor    string
	Attached bool
	// Inventory is required for automatic moves and checked under the registry lock.
	Inventory *ShardInventory
}

type ShardInventory struct {
	Static   []string
	Observed []string
}

type WorkflowRequest struct {
	Partition        *PartitionAdmission
	FreshnessKey     string
	FreshnessVersion int64
	Admission        AdmissionPolicy
	ID               uuid.UUID
	Owner            uuid.UUID
	OwnerClassID     string
	IdempotencyKey   string
	InputHash        []byte
	ConfigEpoch      int64
	Retention        time.Duration
	Root             TaskRequest
}

// WorkflowInputHash binds a scheduled start to its requested execution time.
// Timestamps must have microsecond precision, matching the SQL stores.
func WorkflowInputHash(operation string, version int, payload []byte, availableAt time.Time) [sha256.Size]byte {
	input := operation + "\x00" + strconv.Itoa(version) + "\x00" + string(payload)
	if !availableAt.IsZero() {
		input += "\x00" + availableAt.UTC().Format(time.RFC3339Nano)
	}
	return sha256.Sum256([]byte(input))
}

// WorkflowFreshnessHash binds replacement metadata to an idempotency receipt.
func WorkflowFreshnessHash(operation string, version int, payload []byte, at time.Time, key string, revision int64) [sha256.Size]byte {
	base := WorkflowInputHash(operation, version, payload, at)
	if key == "" && revision == 0 {
		return base
	}
	return sha256.Sum256([]byte(string(base[:]) + "\x00" + key + "\x00" + strconv.FormatInt(revision, 10)))
}

// DeduplicatedRequestKey scopes content-addressed requests to the registered
// class and the caller-provided freshness key, both bound by the store/hash.
func DeduplicatedRequestKey(hash [sha256.Size]byte) string {
	return "dedup:" + hex.EncodeToString(hash[:])
}

func ValidScheduleTime(t time.Time) bool {
	return t.IsZero() || (t.UTC().Year() >= 2000 && t.UTC().Year() <= 9999 && t.Nanosecond()%1000 == 0)
}

type WorkflowCursor struct {
	CreatedAt time.Time
	ID        uuid.UUID
}

type WorkflowListRequest struct {
	Owner       uuid.UUID
	ConfigEpoch int64
	State       string
	Limit       int
	Before      *WorkflowCursor
}

type WorkflowSummary struct {
	ID           uuid.UUID
	OwnerClassID string
	State        string
	TaskCount    int
	CreatedAt    time.Time
	UpdatedAt    time.Time
}

type WorkflowPage struct {
	Items []WorkflowSummary
	Next  *WorkflowCursor
}

type WorkflowDetail struct {
	Workflow Workflow
	TaskPage TaskPage
}

type Workflow struct {
	ID           uuid.UUID
	OwnerClassID string
	State        string
	RootTaskID   uuid.UUID
	Result       json.RawMessage
	CreatedAt    time.Time
	UpdatedAt    time.Time
}

type TaskCursor struct {
	CreatedAt time.Time
	ID        uuid.UUID
}

type TaskSummary struct {
	ID           uuid.UUID
	WorkflowID   uuid.UUID
	Kind         TaskKind
	Operation    *OperationRef
	ParentTaskID uuid.UUID
	DependsOn    []uuid.UUID
	EmissionKey  string
	State        string
	Attempts     int
	MaxAttempts  int
	AvailableAt  time.Time
	LeaseUntil   *time.Time
	ErrorCode    string
	CreatedAt    time.Time
	UpdatedAt    time.Time
}

type TaskPage struct {
	Items []TaskSummary
	Next  *TaskCursor
}

type TaskChild struct {
	// Cleanup tasks run after their dependencies terminate, including on cancellation.
	Cleanup            bool
	Kind               TaskKind
	Operation          *OperationRef
	EmissionKey        string
	Payload            json.RawMessage
	MaxAttempts        int
	AvailableAt        time.Time
	DependsOn          []uuid.UUID
	DependsOnEmissions []string
}

type TaskOutcome struct {
	Result   json.RawMessage
	Children []TaskChild
	// Continue requests a fenced, durable continuation of the reserved Core
	// partition operation. It cannot be combined with a result or children.
	Continue bool
}

// TaskAddressRepository looks up committed child identities under a single
// parent. The caller's owner class and instance epoch are bound by Core.
type TaskAddressRepository interface {
	ResolveTaskID(context.Context, string, uuid.UUID, int64, uuid.UUID, uuid.UUID, string) (uuid.UUID, error)
	ChildTaskIDs(context.Context, string, uuid.UUID, int64, uuid.UUID, uuid.UUID) (map[string]uuid.UUID, error)
}
