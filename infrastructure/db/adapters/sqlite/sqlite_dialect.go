package sqlite

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/Zubrium/core/v3/infrastructure/db/adapters"
	"github.com/google/uuid"
)

type expandedArray struct{ values []any }

func rewriteSQL(query string, args []any) (string, []any, error) {
	if strings.TrimSpace(query) == "" {
		return "", nil, errors.New("empty SQLite query")
	}
	// Match PostgreSQL's bytewise keyset ordering for engine records.
	query = strings.ReplaceAll(query, `record_key COLLATE "C"`, `record_key COLLATE BINARY`)
	for _, column := range []string{"scope_type", "scope_id"} {
		query = strings.ReplaceAll(query, column+` COLLATE "C"`, column+" COLLATE BINARY")
	}
	query = adapters.ClockAddPattern.ReplaceAllStringFunc(query, func(match string) string {
		return "core_add_duration(core_now(),$" + adapters.ClockAddPattern.FindStringSubmatch(match)[1] + ",'microseconds')"
	})
	query = adapters.NowAddPattern.ReplaceAllStringFunc(query, func(match string) string {
		return "core_add_duration(core_now(),$" + adapters.NowAddPattern.FindStringSubmatch(match)[1] + ",'nanoseconds')"
	})
	query, literals := adapters.ProtectSQLLiterals(query)
	jsonArgs := make(map[int]struct{})
	for _, match := range adapters.JsonCastPattern.FindAllStringSubmatch(query, -1) {
		index, err := strconv.Atoi(match[1])
		if err != nil {
			return "", nil, errors.New("invalid PostgreSQL parameter index")
		}
		jsonArgs[index] = struct{}{}
	}
	query = adapters.JsonContainmentPattern.ReplaceAllString(query, "core_jsonb_contains($1,$2)")
	query = adapters.AnyArrayPattern.ReplaceAllStringFunc(query, func(match string) string {
		parts := adapters.AnyArrayPattern.FindStringSubmatch(match)
		return parts[1] + " IN (__SQLARRAY_" + parts[2] + "__)"
	})
	query = adapters.AllArrayPattern.ReplaceAllStringFunc(query, func(match string) string {
		parts := adapters.AllArrayPattern.FindStringSubmatch(match)
		return parts[1] + " NOT IN (__SQLARRAY_" + parts[2] + "__)"
	})
	query = regexp.MustCompile(`(?i)\barray_agg\s*\(`).ReplaceAllString(query, "json_group_array(")
	query = regexp.MustCompile(`(?i)ARRAY\s*\[\s*\]\s*::\s*(?:text|uuid)\[\]`).ReplaceAllString(query, "'[]'")
	query = regexp.MustCompile(`(?i)unnest\(s\.group_keys\)\s+AS\s+target\(group_key\)`).ReplaceAllString(query, "json_each(s.group_keys) AS target")
	query = regexp.MustCompile(`(?i)target\.group_key\b`).ReplaceAllString(query, "target.value")
	query = adapters.StrposPattern.ReplaceAllString(query, "instr(lower(CAST($1 AS TEXT)),lower($2))")
	query = regexp.MustCompile(`(?i)\bLEAST\s*\(`).ReplaceAllString(query, "MIN(")
	query = regexp.MustCompile(`(?i)\bGREATEST\s*\(`).ReplaceAllString(query, "MAX(")
	query = regexp.MustCompile(`(?i)\bUPDATE\s+([a-z_][a-z0-9_.]*)\s+([a-z_][a-z0-9_]*)\s+SET\b`).ReplaceAllString(query, "UPDATE $1 AS $2 SET")
	query = regexp.MustCompile(`(?i)\bclock_timestamp\(\)|\bnow\(\)`).ReplaceAllString(query, "core_now()")
	query = regexp.MustCompile(`(?i)SELECT\s+pg_notify\([^;]*\)`).ReplaceAllString(query, "SELECT 1")
	query = regexp.MustCompile(`(?is)SELECT\s+pg_advisory_xact_lock\([^;]*\)`).ReplaceAllString(query, "SELECT 1")
	query = regexp.MustCompile(`(?is)SELECT\s+pg_advisory_(?:try_)?lock\([^;]*\)`).ReplaceAllString(query, "SELECT 1")
	query = regexp.MustCompile(`(?is)SELECT\s+pg_advisory_unlock\([^;]*\)`).ReplaceAllString(query, "SELECT 1")
	query = adapters.SchemaPattern.ReplaceAllString(query, "${1}_")
	query = adapters.CastPattern.ReplaceAllString(query, "")
	query = adapters.LockPattern.ReplaceAllString(query, "")
	query = adapters.RestoreSQLLiterals(query, literals)

	arrayValues := make(map[int]expandedArray)
	for index := 1; index <= len(args); index++ {
		marker := fmt.Sprintf("__SQLARRAY_%d__", index)
		if !strings.Contains(query, marker) {
			continue
		}
		values, err := adapters.ArrayArgument(args[index-1])
		if err != nil {
			return "", nil, fmt.Errorf("SQLite array parameter %d: %w", index, err)
		}
		arrayValues[index] = expandedArray{values: values}
	}

	var output strings.Builder
	output.Grow(len(query) + len(args)*2)
	bound := make([]any, 0, len(args))
	for i := 0; i < len(query); {
		if query[i] == '\'' {
			output.WriteByte(query[i])
			i++
			for i < len(query) {
				output.WriteByte(query[i])
				if query[i] == '\'' {
					if i+1 < len(query) && query[i+1] == '\'' {
						output.WriteByte(query[i+1])
						i += 2
						continue
					}
					i++
					break
				}
				i++
			}
			continue
		}
		if query[i] == '"' || query[i] == '`' {
			quote := query[i]
			output.WriteByte(quote)
			i++
			for i < len(query) {
				output.WriteByte(query[i])
				if query[i] == quote {
					if i+1 < len(query) && query[i+1] == quote {
						output.WriteByte(query[i+1])
						i += 2
						continue
					}
					i++
					break
				}
				i++
			}
			continue
		}
		if strings.HasPrefix(query[i:], "__SQLARRAY_") {
			markerStart := i + len("__SQLARRAY_")
			end := strings.Index(query[markerStart:], "__")
			if end < 0 {
				return "", nil, errors.New("invalid SQLite array expansion marker")
			}
			markerEnd := markerStart + end + 2
			marker := query[markerStart : markerEnd-2]
			index, err := strconv.Atoi(marker)
			if err != nil {
				return "", nil, errors.New("invalid SQLite array expansion index")
			}
			array, ok := arrayValues[index]
			if !ok {
				return "", nil, fmt.Errorf("SQLite array parameter %d is missing", index)
			}
			if len(array.values) == 0 {
				output.WriteString("SELECT NULL WHERE 0")
			} else {
				for valueIndex, value := range array.values {
					if valueIndex > 0 {
						output.WriteByte(',')
					}
					output.WriteByte('?')
					bound = append(bound, normalizeArgument(value, false))
				}
			}
			i = markerEnd
			continue
		}
		if query[i] == '$' && i+1 < len(query) && query[i+1] >= '0' && query[i+1] <= '9' {
			j := i + 1
			for j < len(query) && query[j] >= '0' && query[j] <= '9' {
				j++
			}
			index, err := strconv.Atoi(query[i+1 : j])
			if err != nil || index < 1 || index > len(args) {
				return "", nil, fmt.Errorf("SQLite query references invalid PostgreSQL parameter %q", query[i:j])
			}
			if _, expanded := arrayValues[index]; expanded {
				return "", nil, fmt.Errorf("SQLite array parameter %d is used outside an array operator", index)
			}
			output.WriteByte('?')
			_, isJSON := jsonArgs[index]
			bound = append(bound, normalizeArgument(args[index-1], isJSON))
			i = j
			continue
		}
		output.WriteByte(query[i])
		i++
	}
	return strings.TrimSpace(output.String()), bound, nil
}

func normalizeArgument(value any, jsonValue bool) any {
	switch typed := value.(type) {
	case uuid.UUID:
		return typed.String()
	case *uuid.UUID:
		if typed == nil {
			return nil
		}
		return typed.String()
	case time.Time:
		return FormatSQLiteTime(typed)
	case *time.Time:
		if typed == nil {
			return nil
		}
		return FormatSQLiteTime(*typed)
	case json.RawMessage:
		return string(typed)
	case []byte:
		if jsonValue {
			return string(typed)
		}
		return typed
	case []string:
		encoded, _ := json.Marshal(typed)
		return string(encoded)
	default:
		return value
	}
}

func FormatSQLiteTime(value time.Time) string {
	// Persistent timestamps use the microsecond precision shared by all three
	// database dialects. This keeps offline transfers lossless.
	return value.UTC().Truncate(time.Microsecond).Format("2006-01-02T15:04:05.000000000Z")
}
