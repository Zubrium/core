package coordination

import (
	"errors"
	"time"
)

var ErrExecutorUnavailable = errors.New("no compatible task executor is active")

type AdmissionMode string

const (
	RequireExecutor AdmissionMode = "require_executor"
	AllowQueued     AdmissionMode = "allow_queued"
	Scheduled       AdmissionMode = "scheduled"
)

// AdmissionPolicy is registered per task class by the composition root.
type AdmissionPolicy struct {
	Mode       AdmissionMode
	MaxPending int
}

// ConfigValid validates the policy independently of a request's schedule.
func (p AdmissionPolicy) ConfigValid() bool {
	return p.MaxPending >= 1 && p.MaxPending <= 1000000 &&
		(p.Mode == RequireExecutor || p.Mode == AllowQueued || p.Mode == Scheduled)
}

func (p AdmissionPolicy) Valid(at time.Time) bool {
	if !p.ConfigValid() {
		return false
	}
	switch p.Mode {
	case RequireExecutor, AllowQueued:
		return at.IsZero()
	case Scheduled:
		return !at.IsZero() && ValidScheduleTime(at)
	default:
		return false
	}
}

// UniformAdmission constructs an explicit policy map for the given classes.
func UniformAdmission(classes []string, policy AdmissionPolicy) map[string]AdmissionPolicy {
	result := make(map[string]AdmissionPolicy, len(classes))
	for _, class := range classes {
		result[class] = policy
	}
	return result
}
