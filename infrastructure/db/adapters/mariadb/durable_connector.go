package mariadb

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"strconv"
)

// durableConnector rejects unsafe physical connections before database/sql
// can place them in the pool.
type durableConnector struct{ driver.Connector }

type durabilityInspectionError struct{ error }

func (e durabilityInspectionError) Unwrap() error { return e.error }

func (c durableConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.Connector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	if err = inspectDurableConnection(ctx, conn); err != nil {
		_ = conn.Close()
		return nil, durabilityInspectionError{err}
	}
	return conn, nil
}

func inspectDurableConnection(ctx context.Context, conn driver.Conn) error {
	query, ok := conn.(driver.QueryerContext)
	if !ok {
		return errors.New("MariaDB connection cannot inspect durability")
	}
	rows, err := query.QueryContext(ctx, durabilitySQL, nil)
	if err != nil {
		return fmt.Errorf("inspect MariaDB durability settings: %w", err)
	}
	values := make([]driver.Value, 3)
	err = rows.Next(values)
	closeErr := rows.Close()
	if err != nil || closeErr != nil {
		return fmt.Errorf("read MariaDB durability settings: %w", errors.Join(err, closeErr))
	}
	var settings [3]int64
	for i, value := range values {
		switch v := value.(type) {
		case int64:
			settings[i] = v
		case uint64:
			if v > 1<<63-1 {
				return errors.New("invalid MariaDB durability setting")
			}
			settings[i] = int64(v)
		case []byte:
			settings[i], err = strconv.ParseInt(string(v), 10, 64)
		case string:
			settings[i], err = strconv.ParseInt(v, 10, 64)
		default:
			err = errors.New("invalid MariaDB durability setting")
		}
		if err != nil {
			return err
		}
	}
	return checkDurability(settings[0], settings[1], settings[2])
}
