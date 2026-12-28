package handlers

import corecoord "github.com/Zubrium/core/v3/domain/coordination"

type AdmissionPolicy = corecoord.AdmissionPolicy
type FreshnessPolicy = corecoord.FreshnessPolicy
type FreshnessMode = corecoord.FreshnessMode
type AdmissionMode = corecoord.AdmissionMode

const (
	KeepUntilComplete = corecoord.KeepUntilComplete
	ExpireAfter       = corecoord.ExpireAfter
	LatestOnly        = corecoord.LatestOnly
	Deduplicate       = corecoord.Deduplicate
	RequireExecutor   = corecoord.RequireExecutor
	AllowQueued       = corecoord.AllowQueued
	Scheduled         = corecoord.Scheduled
)

func UniformAdmission(classes []string, policy AdmissionPolicy) map[string]AdmissionPolicy {
	return corecoord.UniformAdmission(classes, policy)
}
