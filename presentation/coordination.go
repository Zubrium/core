package presentation

import (
	"github.com/Zubrium/core/v3/presentation/handlers"
)

var ErrCoordinatorConflict = handlers.ErrCoordinatorConflict
var ErrCoordinatorLeaseLost = handlers.ErrCoordinatorLeaseLost
var ErrCoordinatorConfigDiff = handlers.ErrCoordinatorConfigDiff
var ErrTaskMissing = handlers.ErrTaskMissing
var ErrTaskNotOwned = handlers.ErrTaskNotOwned
var ErrCoordinatorStale = handlers.ErrCoordinatorStale
var ErrCoordinatorInvalid = handlers.ErrCoordinatorInvalid
var ErrCoordinatorLimit = handlers.ErrCoordinatorLimit
var ErrExecutorUnavailable = handlers.ErrExecutorUnavailable

type WorkflowRequest = handlers.WorkflowRequest
type WorkflowStartRequest = handlers.WorkflowStartRequest
type WorkflowReceipt = handlers.WorkflowReceipt
type WorkflowClient = handlers.WorkflowClient
type WorkflowControl = handlers.WorkflowControl
type TaskResult = handlers.TaskResult
type TaskPoolConfig = handlers.TaskPoolConfig

func IsCoordinatorConflict(err error) bool { return handlers.IsCoordinatorConflict(err) }

type CoordinatorAuthorizationCapability = handlers.CoordinatorAuthorizationCapability
