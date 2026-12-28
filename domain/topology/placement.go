package topology

// MaxPartitions bounds the memory required for a placement map.
const MaxPartitions uint32 = 65536

type Strategy string

const (
	Single   Strategy = "single"
	Global   Strategy = "global"
	Hash     Strategy = "hash"
	Affinity Strategy = "affinity"
	Striped  Strategy = "striped"
)

// Placement defines immutable logical boundaries, independent of physical owners.
type Placement struct {
	Strategy   Strategy `json:"strategy"`
	Partitions uint32   `json:"partitions"`
	Stripes    uint32   `json:"stripes"`
}

func (p Placement) Valid() bool {
	if p.Partitions > MaxPartitions {
		return false
	}
	switch p.Strategy {
	case Single, Global:
		return p.Partitions == 1 && p.Stripes == 0
	case Hash, Affinity:
		return p.Partitions > 1 && p.Stripes == 0
	case Striped:
		return p.Stripes >= 2 && p.Stripes <= p.Partitions
	}
	return false
}
