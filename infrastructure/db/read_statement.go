package db

import "strings"

// readStatement recognizes the restricted SQL used by Core's read paths.
// Anything ambiguous requires a write proof, including multiple statements,
// comments, quoted function names and functions outside the read-only list.
func readStatement(q string) bool {
	for i := 0; i < len(q); i++ {
		if q[i] >= 128 {
			return false
		}
	}
	q = strings.TrimLeft(q, " \t\n\v\f\r")
	if len(q) < 6 || !strings.EqualFold(q[:6], "SELECT") || len(q) > 6 && !sqlSpace(q[6]) {
		return false
	}
	return readOnlyTail(q[6:])
}

func sqlSpace(c byte) bool { return c == ' ' || c >= '\t' && c <= '\r' }
func sqlWord(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_'
}

// These are Core's read-only SQL functions and SQL constructs that may precede
// a parenthesis. Unknown functions may have side effects and require a proof.
func readCall(name string) bool {
	switch strings.ToUpper(name) {
	case "COUNT", "SUM", "MIN", "MAX", "AVG", "COALESCE", "NULLIF", "CAST",
		"LOWER", "UPPER", "LENGTH", "SUBSTR", "SUBSTRING", "STRPOS", "ARRAY_AGG", "UNNEST",
		"NOW", "CLOCK_TIMESTAMP", "CURRENT_DATABASE", "CURRENT_SCHEMA", "HASHTEXT", "HAS_TABLE_PRIVILEGE",
		"HAS_SCHEMA_PRIVILEGE", "HAS_SEQUENCE_PRIVILEGE", "HAS_DATABASE_PRIVILEGE", "PG_HAS_ROLE",
		"PG_IS_IN_RECOVERY", "PG_LAST_XACT_REPLAY_TIMESTAMP", "PG_BACKEND_PID", "TO_REGCLASS", "OIDVECTORTYPES",
		"JSON_EXTRACT", "JSONB_EXTRACT_PATH", "JSONB_TYPEOF", "JSON_TYPE", "JSON_VALID", "STRFTIME", "DATETIME",
		"EXISTS", "IN", "AND", "OR", "NOT", "ANY", "ALL", "OVER", "FILTER", "USING", "AS", "SELECT",
		"WHERE", "ON", "WHEN", "THEN", "ELSE", "BY", "DISTINCT", "FROM", "JOIN", "LATERAL", "VALUES",
		"BETWEEN", "CASE", "EXTRACT", "ARRAY", "ROW", "GREATEST", "LEAST":
		return true
	}
	return false
}

func writeWord(word string) bool {
	switch len(word) {
	case 2:
		return strings.EqualFold(word, "DO")
	case 3:
		return strings.EqualFold(word, "FOR")
	case 4:
		return strings.EqualFold(word, "INTO") || strings.EqualFold(word, "LOCK") || strings.EqualFold(word, "COPY") || strings.EqualFold(word, "CALL")
	case 5:
		return strings.EqualFold(word, "MERGE")
	case 6:
		return strings.EqualFold(word, "INSERT") || strings.EqualFold(word, "UPDATE") || strings.EqualFold(word, "DELETE")
	case 7:
		return strings.EqualFold(word, "OUTFILE")
	case 8:
		return strings.EqualFold(word, "DUMPFILE")
	case 9:
		return strings.EqualFold(word, "PROCEDURE")
	}
	return false
}

func readOnlyTail(q string) bool {
	if strings.ContainsAny(q, ";\\`@#[]\x00") || strings.Contains(q, "--") || strings.Contains(q, "/*") || strings.Contains(q, "*/") || strings.Contains(q, ":=") {
		return false
	}
	for i := 0; i < len(q); {
		c := q[i]
		if c == '\'' || c == '"' {
			quote := c
			i++
			closed := false
			for i < len(q) {
				if q[i] != quote {
					i++
					continue
				}
				if i+1 < len(q) && q[i+1] == quote {
					i += 2
					continue
				}
				i++
				closed = true
				break
			}
			if !closed {
				return false
			}
			if quote == '"' {
				j := i
				for j < len(q) && sqlSpace(q[j]) {
					j++
				}
				if j < len(q) && q[j] == '(' {
					return false
				}
			}
			continue
		}
		if c == '$' {
			i++
			start := i
			for i < len(q) && q[i] >= '0' && q[i] <= '9' {
				i++
			}
			if i == start || i < len(q) && sqlWord(q[i]) {
				return false
			}
			continue
		}
		if !sqlWord(c) {
			i++
			continue
		}
		start := i
		for i < len(q) && sqlWord(q[i]) {
			i++
		}
		word := q[start:i]
		if writeWord(word) {
			return false
		}
		j := i
		for j < len(q) && sqlSpace(q[j]) {
			j++
		}
		if j < len(q) && q[j] == '(' {
			if !readCall(word) {
				return false
			}
			k := start - 1
			for k >= 0 && sqlSpace(q[k]) {
				k--
			}
			if k >= 0 && q[k] == '.' {
				prefix := strings.TrimSpace(q[:k])
				if len(prefix) < len("pg_catalog") || !strings.EqualFold(prefix[len(prefix)-len("pg_catalog"):], "pg_catalog") ||
					len(prefix) > len("pg_catalog") && (sqlWord(prefix[len(prefix)-len("pg_catalog")-1]) || prefix[len(prefix)-len("pg_catalog")-1] == '.') {
					return false
				}
			}
		}
	}
	return true
}
