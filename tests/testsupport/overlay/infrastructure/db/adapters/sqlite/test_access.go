//go:build core_test_sources

package sqlite

import "gorm.io/gorm"

func (d *SQLiteDatabase) TestORM() *gorm.DB { return d.orm }

var MigrateSQLite = migrateSQLite
