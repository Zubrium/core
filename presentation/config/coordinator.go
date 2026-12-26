package config

import (
	"time"

	appcoord "github.com/Zubrium/core/v2/application/coordination"
)

// CoordinatorRuntimeConfig contains explicit operational limits. Component
// contracts and task handlers are collected from the selected composition;
// Core passes only their neutral descriptors into the workflow service.
type CoordinatorRuntimeConfig struct {
	Fingerprint        string
	InstanceLease      time.Duration
	HeartbeatInterval  time.Duration
	RetryBase          time.Duration
	RetryMaximum       time.Duration
	MaxAttempts        int
	MaxWorkflowTasks   int
	MaxChildrenPerTask int
	WorkflowRetention  time.Duration
	ShutdownTimeout    time.Duration
	TaskClasses        []string
	Pools              []appcoord.TaskPoolConfig
}
