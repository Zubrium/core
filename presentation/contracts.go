package presentation

import (
	"context"
	"time"

	"github.com/Zubrium/core/v2/presentation/handlers"
)

type AccessAction = handlers.AccessAction
type AccessLevel = handlers.AccessLevel

const AccessActionRead = handlers.AccessActionRead
const AccessActionWrite = handlers.AccessActionWrite
const AccessActionDelete = handlers.AccessActionDelete
const AccessActionUpload = handlers.AccessActionUpload
const AccessActionManage = handlers.AccessActionManage
const AccessLevelNone = handlers.AccessLevelNone
const AccessLevelRead = handlers.AccessLevelRead
const AccessLevelWrite = handlers.AccessLevelWrite

func ValidAccessGroupKey(value string) bool      { return handlers.ValidAccessGroupKey(value) }
func ValidAccessAction(action AccessAction) bool { return handlers.ValidAccessAction(action) }

type Task = handlers.Task
type TaskKind = handlers.TaskKind

const TaskKindOperation = handlers.TaskKindOperation
const TaskKindJoin = handlers.TaskKindJoin

type OperationRef = handlers.OperationRef
type TaskChild = handlers.TaskChild
type TaskOutcome = handlers.TaskOutcome
type Workflow = handlers.Workflow
type WorkflowSummary = handlers.WorkflowSummary
type WorkflowPage = handlers.WorkflowPage
type WorkflowDetail = handlers.WorkflowDetail
type WorkflowCursor = handlers.WorkflowCursor
type WorkflowListFilter = handlers.WorkflowListFilter
type WorkflowDetailFilter = handlers.WorkflowDetailFilter
type TaskCursor = handlers.TaskCursor
type TaskSummary = handlers.TaskSummary
type TaskPage = handlers.TaskPage
type CoordinatorDescriptor = handlers.CoordinatorDescriptor
type BuildPlan = handlers.BuildPlan
type OperationExecutor = handlers.OperationExecutor
type OperationExecutorFunc = handlers.OperationExecutorFunc
type TaskFailure = handlers.TaskFailure
type RuntimeRegistry = handlers.RuntimeRegistry
type RuntimeComponent = handlers.RuntimeComponent
type ManagedComponent = handlers.ManagedComponent
type CurrentReadiness = handlers.CurrentReadiness
type FailureSource = handlers.FailureSource
type ActivatableComponent = handlers.ActivatableComponent
type FinalActivator = handlers.FinalActivator
type PreStopComponent = handlers.PreStopComponent
type ComponentFactory = handlers.ComponentFactory
type ComponentApplication = handlers.ComponentApplication

var ErrComponentPlanInvalid = handlers.ErrComponentPlanInvalid
var ErrComponentAlreadyRegistered = handlers.ErrComponentAlreadyRegistered
var ErrComponentUnavailable = handlers.ErrComponentUnavailable
var ErrComponentPanic = handlers.ErrComponentPanic
var ErrCoordinatorNotReady = handlers.ErrCoordinatorNotReady
var ErrCoordinatorInputInvalid = handlers.ErrCoordinatorInputInvalid

func NewRuntimeRegistry() *RuntimeRegistry { return handlers.NewRuntimeRegistry() }
func NewTaskFailure(code string, retryable bool) *TaskFailure {
	return handlers.NewTaskFailure(code, retryable)
}
func Compose(ctx context.Context, plan BuildPlan, registry *RuntimeRegistry, shutdownTimeout time.Duration) (*ComponentApplication, error) {
	return handlers.Compose(ctx, plan, registry, shutdownTimeout)
}
