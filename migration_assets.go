// Package core exposes the embedded Atlas migration assets.
package core

import (
	"embed"
	"io/fs"
)

//go:embed migrations/atlas.hcl migrations/history/*/*
var migrationAssets embed.FS

// MigrationAssets returns the Atlas configuration and migration histories.
func MigrationAssets() fs.FS {
	assets, err := fs.Sub(migrationAssets, "migrations")
	if err != nil {
		panic(err)
	}
	return assets
}
