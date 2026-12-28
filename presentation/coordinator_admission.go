package presentation

import "github.com/Zubrium/core/v3/presentation/handlers"

type AdmissionPolicy = handlers.AdmissionPolicy
type FreshnessPolicy = handlers.FreshnessPolicy
type FreshnessMode = handlers.FreshnessMode
type AdmissionMode = handlers.AdmissionMode

const (
	KeepUntilComplete = handlers.KeepUntilComplete
	ExpireAfter       = handlers.ExpireAfter
	LatestOnly        = handlers.LatestOnly
	Deduplicate       = handlers.Deduplicate
	RequireExecutor   = handlers.RequireExecutor
	AllowQueued       = handlers.AllowQueued
	Scheduled         = handlers.Scheduled
)

func UniformAdmission(classes []string, policy AdmissionPolicy) map[string]AdmissionPolicy {
	return handlers.UniformAdmission(classes, policy)
}
