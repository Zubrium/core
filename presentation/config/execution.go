package config

// ExecutionProfile controls which background responsibilities this process runs.
// Server deployments can combine profiles sharing the same durable system DB.
type ExecutionProfile string

const (
	Full        ExecutionProfile = "full"
	Gateway     ExecutionProfile = "gateway"
	Worker      ExecutionProfile = "worker"
	Maintenance ExecutionProfile = "maintenance"
)

func (p ExecutionProfile) RunsWorkers() bool     { return p == Full || p == Worker }
func (p ExecutionProfile) RunsMaintenance() bool { return p == Full || p == Maintenance }
func (p ExecutionProfile) ServesGateway() bool   { return p == Full || p == Gateway }
