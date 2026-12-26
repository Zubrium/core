//go:build core_test_sources

package adapters

import "io/fs"

func SetTestMigrations(files fs.FS) { migrationFiles = files }
