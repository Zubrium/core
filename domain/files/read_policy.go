package files

import "time"

type ActiveReadMode string

const (
	RevokeActive ActiveReadMode = "revoke"
	DrainActive  ActiveReadMode = "drain"
)

// ReadPolicy bounds the lifetime of an already authorized file stream.
type ReadPolicy struct {
	Mode            ActiveReadMode
	MaxLifetime     time.Duration
	RecheckInterval time.Duration
	CheckTimeout    time.Duration
}

func (p ReadPolicy) Valid() bool {
	if p.MaxLifetime <= 0 {
		return false
	}
	switch p.Mode {
	case RevokeActive:
		return p.RecheckInterval > 0 && p.CheckTimeout > 0 && p.RecheckInterval <= p.MaxLifetime && p.CheckTimeout <= p.MaxLifetime
	case DrainActive:
		return p.RecheckInterval == 0 && p.CheckTimeout == 0
	default:
		return false
	}
}
