//go:build core_test_sources

package mariadb

import (
	"database/sql"

	"gorm.io/gorm"
)

func (d *MariaDB) TestORM() *gorm.DB { return d.orm }
func (d *MariaDB) TestSQL() *sql.DB  { return d.sql }
