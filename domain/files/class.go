package files

// Class selects explicit durability and active-read policies for an immutable file.
type Class string

const (
	Critical    Class = "critical"
	Rebuildable Class = "rebuildable"
	Ephemeral   Class = "ephemeral"
)

func (c Class) Valid() bool {
	return c == Critical || c == Rebuildable || c == Ephemeral
}

func Classes() []Class { return []Class{Critical, Rebuildable, Ephemeral} }
