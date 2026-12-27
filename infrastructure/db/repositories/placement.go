package repositories

import (
	"context"
	"encoding/json"
	"errors"
	"math"

	"github.com/Zubrium/core/v3/domain/topology"
	"github.com/Zubrium/core/v3/infrastructure/db"
)

type PlacementCatalog struct{ Pool db.Pool }

var _ topology.Catalog = PlacementCatalog{}

type placementManifest struct {
	Policy topology.Placement `json:"policy"`
	Owners []string           `json:"owners"`
}

func encodePlacement(m topology.Map) (string, error) {
	if !m.Valid() {
		return "", topology.ErrInvalidMap
	}
	b, err := json.Marshal(placementManifest{m.Policy, m.Owners})
	return string(b), err
}

func (c PlacementCatalog) Load(ctx context.Context, module, ns string) (topology.Map, error) {
	if !moduleIDPattern.MatchString(module) || !validModuleNamespace(ns) {
		return topology.Map{}, topology.ErrInvalidMap
	}
	var gen int64
	var raw string
	err := c.Pool.QueryRow(ctx, `SELECT generation,manifest FROM coordination.placements WHERE engine_id=$1 AND namespace=$2`, module, ns).Scan(&gen, &raw)
	if errors.Is(err, db.ErrNoRows) {
		return topology.Map{}, topology.ErrMissingMap
	}
	if err != nil {
		return topology.Map{}, err
	}
	var body placementManifest
	if json.Unmarshal([]byte(raw), &body) != nil {
		return topology.Map{}, topology.ErrInvalidMap
	}
	m := topology.Map{Generation: gen, Policy: body.Policy, Owners: body.Owners}
	// Reject unexpected fields, duplicate keys and non-canonical representations.
	canonical, err := encodePlacement(m)
	if err != nil || canonical != raw {
		return topology.Map{}, topology.ErrInvalidMap
	}
	return m, nil
}

func (c PlacementCatalog) Create(ctx context.Context, module, ns string, initial topology.Map) error {
	if !moduleIDPattern.MatchString(module) || !validModuleNamespace(ns) || initial.Generation != 1 {
		return topology.ErrInvalidMap
	}
	raw, err := encodePlacement(initial)
	if err != nil {
		return err
	}
	_, err = c.Pool.Exec(ctx, `INSERT INTO coordination.placements(engine_id,namespace,generation,manifest) VALUES($1,$2,1,$3)`, module, ns, raw)
	if db.IsUniqueViolation(err) {
		return topology.ErrStaleMap
	}
	return err
}

func (c PlacementCatalog) Move(ctx context.Context, module, ns string, expected int64, part uint32, source, target string) error {
	m, err := c.Load(ctx, module, ns)
	if err != nil {
		return err
	}
	if m.Generation != expected {
		return topology.ErrStaleMap
	}
	if expected == math.MaxInt64 || part >= m.Policy.Partitions || target == source {
		return topology.ErrInvalidMap
	}
	if m.Owners[part] != source {
		return topology.ErrStaleMap
	}
	m.Owners[part] = target
	raw, err := encodePlacement(m)
	if err != nil {
		return err
	}
	tag, err := c.Pool.Exec(ctx, `UPDATE coordination.placements SET generation=generation+1,manifest=$1 WHERE engine_id=$2 AND namespace=$3 AND generation=$4`, raw, module, ns, expected)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return topology.ErrStaleMap
	}
	return nil
}

func (c PlacementCatalog) Configured(ctx context.Context) (bool, error) {
	var n int
	err := c.Pool.QueryRow(ctx, `SELECT count(*) FROM coordination.placements`).Scan(&n)
	return n > 0, err
}
