package topology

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
	Strategy   Strategy
	Partitions uint32
	Stripes    uint32
}

func (p Placement) Valid() bool {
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
