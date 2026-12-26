package mariadb

import (
	"errors"
	"net"
	"net/url"
	"strings"

	mysqlDriver "github.com/go-sql-driver/mysql"
)

// MariaDB URLs contain only an explicit TCP endpoint, database and credentials.
// Connection behavior is configured by Core and cannot be overridden by a URL.
func MariaURLConfig(raw string) (*mysqlDriver.Config, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "mariadb" || u.User == nil || u.Host == "" ||
		u.RawQuery != "" || u.Fragment != "" || strings.Count(u.Path, "/") != 1 || len(u.Path) < 2 {
		return nil, errors.New("invalid MariaDB URL")
	}
	password, ok := u.User.Password()
	if !ok || u.User.Username() == "" || password == "" {
		return nil, errors.New("MariaDB credentials are required")
	}
	if _, _, err := net.SplitHostPort(u.Host); err != nil {
		return nil, errors.New("MariaDB TCP port is required")
	}
	cfg := mysqlDriver.NewConfig()
	cfg.User, cfg.Passwd, cfg.Net, cfg.Addr, cfg.DBName = u.User.Username(), password, "tcp", u.Host, strings.TrimPrefix(u.Path, "/")
	cfg.ClientFoundRows = false
	return cfg, nil
}
