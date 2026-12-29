package adapters

import (
	"fmt"
	"regexp"
	"strings"

	"github.com/google/uuid"
)

var (
	JsonCastPattern        = regexp.MustCompile(`\$(\d+)\s*::\s*jsonb\b`)
	AnyArrayPattern        = regexp.MustCompile(`(?i)([a-z_][a-z0-9_.]*)\s*=\s*ANY\(\$(\d+)::(?:uuid|text)\[\]\)`)
	AllArrayPattern        = regexp.MustCompile(`(?i)([a-z_][a-z0-9_.]*)\s*(?:<>|!=)\s*ALL\(\$(\d+)::text\[\]\)`)
	CastPattern            = regexp.MustCompile(`(?i)::\s*(?:double\s+precision|timestamptz|uuid|text|jsonb|bigint|integer|smallint|boolean|text\[\]|uuid\[\])`)
	LockPattern            = regexp.MustCompile(`(?is)\s+FOR\s+(?:UPDATE|SHARE)(?:\s+OF\s+[a-z0-9_,.]+)?(?:\s+SKIP\s+LOCKED)?`)
	ClockAddPattern        = regexp.MustCompile(`(?i)clock_timestamp\(\)\s*\+\s*\(\s*\$(\d+)::bigint\s*\*\s*interval\s*'1\s+microsecond'\s*\)`)
	NowAddPattern          = regexp.MustCompile(`(?i)now\(\)\s*\+\s*make_interval\(\s*secs\s*=>\s*\$(\d+)::double\s+precision\s*/\s*1000000000\.0\s*\)`)
	JsonContainmentPattern = regexp.MustCompile(`(?i)([a-z_][a-z0-9_.]*)\s*@>\s*(\$\d+)(?:::\s*jsonb)?`)
	StrposPattern          = regexp.MustCompile(`(?i)strpos\(\s*lower\(([^()]*)\)\s*,\s*lower\(([^()]*)\)\s*\)`)
	SchemaPattern          = regexp.MustCompile(`\b(access|files|uploads|file_index|data|coordination)\.`)
)

func ProtectSQLLiterals(query string) (string, []string) {
	// Most repository statements have no quoted literals. Preserve the
	// original string in that case instead of copying it byte by byte.
	if !strings.ContainsAny(query, "'\"\x60") {
		return query, []string{}
	}
	var output strings.Builder
	output.Grow(len(query))
	literals := make([]string, 0)
	for i := 0; i < len(query); {
		quote := query[i]
		if quote != '\'' && quote != '"' && quote != '`' {
			output.WriteByte(query[i])
			i++
			continue
		}
		start := i
		i++
		for i < len(query) {
			if query[i] == quote {
				if i+1 < len(query) && query[i+1] == quote {
					i += 2
					continue
				}
				i++
				break
			}
			i++
		}
		literals = append(literals, query[start:i])
		fmt.Fprintf(&output, "__SQLLITERAL_%d__", len(literals)-1)
	}
	return output.String(), literals
}

func RestoreSQLLiterals(query string, literals []string) string {
	for i, literal := range literals {
		query = strings.ReplaceAll(query, fmt.Sprintf("__SQLLITERAL_%d__", i), literal)
	}
	return query
}

func ArrayArgument(value any) ([]any, error) {
	switch values := value.(type) {
	case []string:
		result := make([]any, len(values))
		for i := range values {
			result[i] = values[i]
		}
		return result, nil
	case []uuid.UUID:
		result := make([]any, len(values))
		for i := range values {
			result[i] = values[i].String()
		}
		return result, nil
	case []any:
		return values, nil
	default:
		return nil, fmt.Errorf("unsupported array type %T", value)
	}
}
