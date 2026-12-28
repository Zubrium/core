package coordination

import (
	"errors"
	"regexp"
	"time"
)

var ErrExecutorUnavailable = errors.New("no compatible task executor is active")

type AdmissionMode string

const (
	RequireExecutor AdmissionMode = "require_executor"
	AllowQueued     AdmissionMode = "allow_queued"
	Scheduled       AdmissionMode = "scheduled"
)

type FreshnessMode string

const (
	KeepUntilComplete FreshnessMode = "keep_until_complete"
	ExpireAfter       FreshnessMode = "expire_after"
	LatestOnly        FreshnessMode = "latest_only"
	Deduplicate       FreshnessMode = "deduplicate"
)

// FreshnessPolicy is independent of admission. MaxWait applies until the
// first execution begins, measured from the requested availability time.
type FreshnessPolicy struct {
	Mode    FreshnessMode
	MaxWait time.Duration
}

func (p FreshnessPolicy) Valid() bool {
	switch p.Mode {
	case KeepUntilComplete, LatestOnly, Deduplicate:
		return p.MaxWait == 0
	case ExpireAfter:
		return p.MaxWait >= time.Microsecond && p.MaxWait <= 365*24*time.Hour && p.MaxWait%time.Microsecond == 0
	default:
		return false
	}
}

// AdmissionPolicy is registered per task class by the composition root.
type AdmissionPolicy struct {
	Mode       AdmissionMode
	Freshness  FreshnessPolicy
	MaxPending int
}

// ConfigValid validates the policy independently of a request's schedule.
func (p AdmissionPolicy) ConfigValid() bool {
	return p.Freshness.Valid() && p.MaxPending >= 1 && p.MaxPending <= 1000000 &&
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

var freshnessKeyPattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._:/-]{0,255}$`)

func ValidFreshnessRequest(policy FreshnessPolicy, key string, version int64) bool {
	if !policy.Valid() {
		return false
	}
	if policy.Mode == Deduplicate {
		return freshnessKeyPattern.MatchString(key) && version == 0
	}
	if policy.Mode == LatestOnly {
		return freshnessKeyPattern.MatchString(key) && version > 0
	}
	return key == "" && version == 0
}
