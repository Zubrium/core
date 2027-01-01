package config

import (
	"time"

	appcoord "github.com/Zubrium/core/v3/application/coordination"
	corecoord "github.com/Zubrium/core/v3/domain/coordination"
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
	Admissions         map[string]corecoord.AdmissionPolicy
	CoreAdmission      corecoord.AdmissionPolicy
	Pools              []appcoord.TaskPoolConfig
}
