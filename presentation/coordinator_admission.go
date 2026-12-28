package presentation

import "github.com/Zubrium/core/v3/presentation/handlers"

type AdmissionPolicy = handlers.AdmissionPolicy
type AdmissionMode = handlers.AdmissionMode

const (
	RequireExecutor = handlers.RequireExecutor
	AllowQueued     = handlers.AllowQueued
	Scheduled       = handlers.Scheduled
)

func UniformAdmission(classes []string, policy AdmissionPolicy) map[string]AdmissionPolicy {
	return handlers.UniformAdmission(classes, policy)
}
