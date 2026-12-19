// Package migrations provides the versioned schema assets embedded in Core.
package migrations

import (
	"embed"
	"io/fs"
)

//go:embed postgres/atlas.hcl postgres/migrations/* sqlite/schema.sql
var assets embed.FS

// Postgres returns the Atlas configuration and migration history.
func Postgres() fs.FS {
	sub, err := fs.Sub(assets, "postgres")
	if err != nil {
		panic(err) // The embedded directory is checked at compile time.
	}
	return sub
}

// SQLiteSchema returns the SQLite baseline.
func SQLiteSchema() string {
	data, err := assets.ReadFile("sqlite/schema.sql")
	if err != nil {
		panic(err) // The embedded file is checked at compile time.
	}
	return string(data)
}
