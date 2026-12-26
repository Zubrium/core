package adapters

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	sqldb "github.com/Zubrium/core/v2/infrastructure/db"
	"github.com/google/uuid"
)

func Notification(query string, args []any) (string, bool) {
	if !strings.Contains(strings.ToLower(query), "pg_notify(") {
		return "", false
	}
	if len(args) > 0 {
		return fmt.Sprint(args[len(args)-1]), true
	}
	if strings.Contains(query, "'core_cache_invalidation','*'") {
		return "*", true
	}
	return "*", true
}

func IsTransactionAdvisoryLock(query string) bool {
	return strings.Contains(strings.ToLower(query), "pg_advisory_xact_lock(")
}

func AdvisoryCall(query string, args []any) (key, kind string, ok bool) {
	lower := strings.ToLower(query)
	switch {
	case strings.Contains(lower, "pg_try_advisory_lock("):
		kind = "try"
	case strings.Contains(lower, "pg_advisory_unlock("):
		kind = "unlock"
	case strings.Contains(lower, "pg_advisory_lock("):
		kind = "lock"
	default:
		return "", "", false
	}
	if len(args) == 0 {
		return "", "", false
	}
	return fmt.Sprint(args[0]), kind, true
}

type ErrorRow struct{ Err error }

func (r ErrorRow) Scan(...any) error { return r.Err }

type ValueRow struct{ Values []any }

func (r ValueRow) Scan(dest ...any) error {
	if len(dest) != len(r.Values) {
		return fmt.Errorf("SQL row has %d values, scan requested %d", len(r.Values), len(dest))
	}
	for i, value := range r.Values {
		if err := assignImmediateValue(dest[i], value); err != nil {
			return err
		}
	}
	return nil
}

type scanFunc func(...any) error

func NormalizeScanError(classify func(error) error, scan scanFunc, dest ...any) error {
	raw := make([]any, len(dest))
	post := make([]func() error, len(dest))
	for i, target := range dest {
		switch typed := target.(type) {
		case *sql.NullTime:
			value := new(sql.NullString)
			raw[i] = value
			post[i] = func() error {
				if !value.Valid {
					typed.Valid = false
					return nil
				}
				parsed, err := time.Parse(time.RFC3339Nano, value.String)
				if err != nil {
					return err
				}
				typed.Time, typed.Valid = parsed, true
				return nil
			}
		case *time.Time:
			value := new(sql.NullString)
			raw[i] = value
			post[i] = func() error {
				if !value.Valid {
					return errors.New("unexpected NULL timestamp")
				}
				parsed, err := time.Parse(time.RFC3339Nano, value.String)
				if err == nil {
					*typed = parsed
				}
				return err
			}
		case **time.Time:
			value := new(sql.NullString)
			raw[i] = value
			post[i] = func() error {
				if !value.Valid {
					*typed = nil
					return nil
				}
				parsed, err := time.Parse(time.RFC3339Nano, value.String)
				if err == nil {
					*typed = &parsed
				}
				return err
			}
		case *[]string:
			value := new(sql.NullString)
			raw[i] = value
			post[i] = func() error {
				if !value.Valid {
					*typed = nil
					return nil
				}
				var decoded []string
				if err := json.Unmarshal([]byte(value.String), &decoded); err != nil {
					return err
				}
				*typed = decoded
				return nil
			}
		case *[]uuid.UUID:
			value := new(sql.NullString)
			raw[i] = value
			post[i] = func() error {
				if !value.Valid {
					*typed = nil
					return nil
				}
				var decoded []uuid.UUID
				if err := json.Unmarshal([]byte(value.String), &decoded); err != nil {
					return fmt.Errorf("decode SQL UUID array: %w", err)
				}
				*typed = decoded
				return nil
			}
		case *json.RawMessage:
			value := new(sql.NullString)
			raw[i] = value
			post[i] = func() error {
				if !value.Valid {
					*typed = nil
					return nil
				}
				*typed = append((*typed)[:0], value.String...)
				return nil
			}
		default:
			raw[i] = target
		}
	}
	if err := scan(raw...); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return sqldb.ErrNoRows
		}
		return classify(err)
	}
	for _, convert := range post {
		if convert != nil {
			if err := convert(); err != nil {
				return err
			}
		}
	}
	return nil
}

func assignImmediateValue(target, value any) error {
	switch typed := target.(type) {
	case *bool:
		switch v := value.(type) {
		case bool:
			*typed = v
		case int64:
			*typed = v != 0
		default:
			return fmt.Errorf("cannot scan SQL %T into bool", value)
		}
		return nil
	case *string:
		*typed = fmt.Sprint(value)
		return nil
	default:
		return fmt.Errorf("unsupported SQL immediate row target %T", target)
	}
}
