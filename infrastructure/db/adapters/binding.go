package adapters

import (
	"regexp"
)

var PositionalParameter = regexp.MustCompile(`\$([0-9]+)`)

// GORM binds question marks in occurrence order. The repository SQL uses
// PostgreSQL-style numbered parameters, which can repeat or appear out of order.

type GormResult int64

func (r GormResult) RowsAffected() int64 { return int64(r) }
