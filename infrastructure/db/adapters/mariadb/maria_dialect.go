package mariadb

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/Zubrium/core/v3/infrastructure/db/adapters"
)

var (
	mariaInterval = regexp.MustCompile(`(?i)clock_timestamp\(\)\s*\+\s*\(\s*\$(\d+)::bigint\s*\*\s*interval\s*'1 microsecond'\s*\)`)
	mariaConflict = regexp.MustCompile(`(?is)ON CONFLICT(?:\s*\([^)]*\))?\s+DO NOTHING\b`)
	mariaInsert   = regexp.MustCompile(`(?is)INSERT\s+INTO\s+[^ (]+\s*\(\s*([a-z_]+)`)
	mariaLock     = regexp.MustCompile(`(?i)\s+FOR\s+(UPDATE|SHARE)(?:\s+OF\s+[a-z0-9_,.]+)?`)
)

// rewriteMariaSQL translates the limited PostgreSQL expressions used by Core.
// Unsupported expressions are rejected instead of being sent to a different backend.
func rewriteMariaSQL(query string, args []any) (string, []any, error) {
	if strings.TrimSpace(query) == "" {
		return "", nil, errors.New("empty MariaDB query")
	}
	query = strings.ReplaceAll(query, `record_key COLLATE "C"`, `BINARY record_key`)
	for _, column := range []string{"scope_type", "scope_id"} {
		query = strings.ReplaceAll(query, column+` COLLATE "C"`, "BINARY "+column)
	}
	query = mariaInterval.ReplaceAllStringFunc(query, func(s string) string {
		return "TIMESTAMPADD(MICROSECOND,$" + mariaInterval.FindStringSubmatch(s)[1] + ",UTC_TIMESTAMP(6))"
	})
	query = adapters.NowAddPattern.ReplaceAllStringFunc(query, func(s string) string {
		return "TIMESTAMPADD(MICROSECOND,($" + adapters.NowAddPattern.FindStringSubmatch(s)[1] + " DIV 1000),UTC_TIMESTAMP(6))"
	})
	protected, literals := adapters.ProtectSQLLiterals(query)
	jsonArgs := make(map[int]bool)
	for _, match := range adapters.JsonCastPattern.FindAllStringSubmatch(protected, -1) {
		n, _ := strconv.Atoi(match[1])
		jsonArgs[n] = true
	}
	protected = adapters.JsonContainmentPattern.ReplaceAllString(protected, "JSON_CONTAINS($1,$2)")
	protected = adapters.AnyArrayPattern.ReplaceAllString(protected, "${1} IN (__SQLARRAY_${2}__)")
	protected = adapters.AllArrayPattern.ReplaceAllString(protected, "${1} NOT IN (__SQLARRAY_${2}__)")
	protected = regexp.MustCompile(`(?i)ARRAY\s*\[\s*\]\s*::\s*(?:text|uuid)\[\]`).ReplaceAllString(protected, "__EMPTY_JSON_ARRAY__")
	protected = regexp.MustCompile(`(?i)\barray_agg\s*\(`).ReplaceAllString(protected, "JSON_ARRAYAGG(")
	// MariaDB has no aggregate FILTER. Nulls are removed by the result scanner.
	protected = regexp.MustCompile(`(?is)JSON_ARRAYAGG\(fg\.group_key ORDER BY fg\.group_key\) FILTER \(WHERE fg\.group_key IS NOT NULL AND EXISTS\(.*?visible_access\.access_level>=1\)\)`).ReplaceAllStringFunc(protected, func(s string) string {
		start := strings.Index(s, "WHERE ") + len("WHERE ")
		end := strings.LastIndex(s, "))")
		return "JSON_ARRAYAGG(CASE WHEN " + s[start:end+1] + " THEN fg.group_key ELSE NULL END ORDER BY fg.group_key)"
	})
	protected = regexp.MustCompile(`(?i)JSON_ARRAYAGG\(fg\.group_key ORDER BY fg\.group_key\) FILTER \(WHERE fg\.group_key IS NOT NULL\)`).ReplaceAllString(protected, "JSON_ARRAYAGG(fg.group_key ORDER BY fg.group_key)")
	protected = regexp.MustCompile(`(?i)unnest\(s\.group_keys\)\s+AS\s+target\(group_key\)`).ReplaceAllString(protected, "JSON_TABLE(s.group_keys, __JSONPATH__ COLUMNS (group_key VARCHAR(64) PATH __GROUPPATH__)) AS target")
	protected = adapters.StrposPattern.ReplaceAllString(protected, "LOCATE(lower($2),lower($1))")
	protected = adapters.SchemaPattern.ReplaceAllString(protected, "${1}_")
	protected = adapters.CastPattern.ReplaceAllString(protected, "")
	protected = regexp.MustCompile(`(?i)\bclock_timestamp\(\)|\bnow\(\)`).ReplaceAllString(protected, "UTC_TIMESTAMP(6)")
	protected = mariaLock.ReplaceAllStringFunc(protected, func(s string) string {
		// An exclusive lock is also safe for the shared-lock use sites.
		return " FOR UPDATE"
	})
	protected = regexp.MustCompile(`(?i)\bFOR UPDATE SKIP LOCKED`).ReplaceAllString(protected, "FOR UPDATE SKIP LOCKED")
	protected = regexp.MustCompile(`(?i)\bUPDATE\s+([a-z_][a-z0-9_.]*)\s+([a-z_][a-z0-9_]*)\s+SET\b`).ReplaceAllString(protected, "UPDATE $1 AS $2 SET")
	protected = regexp.MustCompile(`(?i)EXCLUDED\.([a-z_]+)`).ReplaceAllString(protected, "VALUES($1)")
	protected = regexp.MustCompile(`(?i)ON CONFLICT\s*\([^)]*\)\s*DO UPDATE SET`).ReplaceAllString(protected, "ON DUPLICATE KEY UPDATE")
	protected = mariaConflict.ReplaceAllStringFunc(protected, func(s string) string {
		// The first inserted column is non-null and belongs to the unique key.
		// Self-assignment preserves the row and reports zero affected rows.
		m := mariaInsert.FindStringSubmatch(protected[:strings.Index(protected, s)])
		if len(m) != 2 {
			return "__UNSUPPORTED_CONFLICT__"
		}
		return "ON DUPLICATE KEY UPDATE " + m[1] + "=" + m[1]
	})
	protected = strings.ReplaceAll(protected, "__EMPTY_JSON_ARRAY__", "'[]'")
	protected = strings.ReplaceAll(protected, "__JSONPATH__", "'$[*]'")
	protected = strings.ReplaceAll(protected, "__GROUPPATH__", "'$'")
	if strings.Contains(protected, "__UNSUPPORTED_CONFLICT__") || strings.Contains(protected, "make_interval(") || strings.Contains(protected, "interval ") || strings.Contains(protected, " RETURNING ") {
		return "", nil, errors.New("unsupported MariaDB expression")
	}
	arrayMarker := regexp.MustCompile(`__SQLARRAY_(\d+)__`)
	values := append([]any(nil), args...)
	var arrayErr error
	protected = arrayMarker.ReplaceAllStringFunc(protected, func(marker string) string {
		n, _ := strconv.Atoi(arrayMarker.FindStringSubmatch(marker)[1])
		if n < 1 || n > len(args) {
			arrayErr = errors.New("invalid MariaDB array parameter")
			return marker
		}
		items, err := adapters.ArrayArgument(args[n-1])
		if err != nil {
			arrayErr = err
			return marker
		}
		if len(items) == 0 {
			return "SELECT NULL WHERE FALSE"
		}
		params := make([]string, len(items))
		for i, item := range items {
			values = append(values, item)
			params[i] = fmt.Sprintf("$%d", len(values))
		}
		return strings.Join(params, ",")
	})
	if arrayErr != nil {
		return "", nil, arrayErr
	}
	var bound []any
	var bindErr error
	out := adapters.PositionalParameter.ReplaceAllStringFunc(protected, func(s string) string {
		n, err := strconv.Atoi(s[1:])
		if err != nil || n < 1 || n > len(values) {
			bindErr = fmt.Errorf("invalid MariaDB parameter %s", s)
			return s
		}
		v := values[n-1]
		switch x := v.(type) {
		case []string:
			b, err := json.Marshal(x)
			if err != nil {
				bindErr = err
				return s
			}
			v = string(b)
		case json.RawMessage:
			v = string(x)
		case []byte:
			if jsonArgs[n] {
				v = string(x)
			}
		}
		bound = append(bound, v)
		return "?"
	})
	if bindErr != nil {
		return "", nil, bindErr
	}
	return adapters.RestoreSQLLiterals(out, literals), bound, nil
}
