package handlers

import corecoord "github.com/Zubrium/core/v3/domain/coordination"

type AdmissionPolicy = corecoord.AdmissionPolicy
type AdmissionMode = corecoord.AdmissionMode

const (
	RequireExecutor = corecoord.RequireExecutor
	AllowQueued     = corecoord.AllowQueued
	Scheduled       = corecoord.Scheduled
)

func UniformAdmission(classes []string, policy AdmissionPolicy) map[string]AdmissionPolicy {
	return corecoord.UniformAdmission(classes, policy)
}
