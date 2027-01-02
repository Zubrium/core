package configuration

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"strings"

	d "github.com/Zubrium/core/v3/domain/configuration"
)

func schema(f d.Field, depth int) (map[string]any, error) {
	if depth > 12 {
		return nil, d.ErrInvalid
	}
	out := map[string]any{}
	switch f.Type {
	case "string", "number", "boolean":
		out["type"] = f.Type
	case "object":
		if len(f.Fields) == 0 || f.Element != nil {
			return nil, d.ErrInvalid
		}
		properties := map[string]any{}
		required := []string{}
		for k, v := range f.Fields {
			if !d.ValidName(k) {
				return nil, d.ErrInvalid
			}
			child, err := schema(v, depth+1)
			if err != nil {
				return nil, err
			}
			properties[k] = child
			if v.Required {
				required = append(required, k)
			}
		}
		sortStrings(required)
		out["type"] = "object"
		out["properties"] = properties
		out["additionalProperties"] = false
		if len(required) > 0 {
			out["required"] = required
		}
	case "list":
		if f.Element == nil || len(f.Fields) > 0 {
			return nil, d.ErrInvalid
		}
		child, err := schema(*f.Element, depth+1)
		if err != nil {
			return nil, err
		}
		out["type"] = "array"
		out["items"] = child
	default:
		return nil, d.ErrInvalid
	}
	if f.Type != "object" && len(f.Fields) > 0 || f.Type != "list" && f.Element != nil || f.Block && f.Type != "object" && f.Type != "list" {
		return nil, d.ErrInvalid
	}
	if f.Block && (f.Type == "object" && len(f.Fields) == 0 || f.Type == "list" && (f.Element == nil || f.Element.Type != "object")) {
		return nil, d.ErrInvalid
	}
	if f.Description != "" {
		out["description"] = f.Description
	}
	if f.Sensitive {
		out["writeOnly"] = true
	}
	return out, nil
}
func sortStrings(s []string) {
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j] < s[j-1]; j-- {
			s[j], s[j-1] = s[j-1], s[j]
		}
	}
}

// SchemaFor returns the canonical JSON Schema for the supported HCL mapping.
func SchemaFor(fields map[string]d.Field) (json.RawMessage, error) {
	for k := range fields {
		if k == "intent" || k == "depends_on" {
			return nil, d.ErrInvalid
		}
	}
	root, err := schema(d.Field{Type: "object", Fields: fields}, 0)
	if err != nil {
		return nil, err
	}
	return json.Marshal(root)
}

func PrepareDescriptor(v d.Descriptor) (d.Descriptor, error) {
	if !d.ValidName(v.Type) || !d.ValidName(v.Access.ReadGroup) || !d.ValidName(v.Access.WriteGroup) || len(v.Fields) == 0 || len(v.Operations) == 0 {
		return v, d.ErrInvalid
	}
	seen := map[string]bool{}
	for _, op := range v.Operations {
		if seen[op] || op != "create" && op != "update" && op != "delete" && op != "adopt" {
			return v, d.ErrInvalid
		}
		seen[op] = true
	}
	expected, err := SchemaFor(v.Fields)
	if err != nil {
		return v, err
	}
	var supplied any
	if len(v.JSONSchema) == 0 || json.Unmarshal(v.JSONSchema, &supplied) != nil {
		return v, d.ErrInvalid
	}
	canonical, err := json.Marshal(supplied)
	if err != nil || string(canonical) != string(expected) {
		return v, d.ErrInvalid
	}
	for k, f := range v.Outputs {
		if !d.ValidName(k) || f.Sensitive || hasSensitive(f) {
			return v, d.ErrInvalid
		}
		if _, err = schema(f, 0); err != nil {
			return v, err
		}
	}
	v.JSONSchema = expected
	v.SchemaDigest = ""
	b, err := json.Marshal(v)
	if err != nil {
		return v, err
	}
	sum := sha256.Sum256(b)
	v.SchemaDigest = hex.EncodeToString(sum[:])
	return v, nil
}
func hasSensitive(f d.Field) bool {
	if f.Sensitive {
		return true
	}
	for _, v := range f.Fields {
		if hasSensitive(v) {
			return true
		}
	}
	return f.Element != nil && hasSensitive(*f.Element)
}

// A reference is an entire value, never string interpolation.
func reference(v any) (string, bool) {
	m, ok := v.(map[string]any)
	if !ok || len(m) != 1 {
		return "", false
	}
	s, ok := m["$ref"].(string)
	return s, ok && s != ""
}
func validate(f d.Field, v any, path string, allowRef bool, checkRef func(string, d.Field) bool) []d.Diagnostic {
	fail := func() []d.Diagnostic { return []d.Diagnostic{{Path: path, Code: "INVALID_TYPE", Level: "error"}} }
	if ref, ok := reference(v); ok {
		if allowRef && checkRef(ref, f) {
			return nil
		}
		return fail()
	}
	switch f.Type {
	case "string":
		if _, ok := v.(string); !ok {
			return fail()
		}
	case "boolean":
		if _, ok := v.(bool); !ok {
			return fail()
		}
	case "number":
		switch n := v.(type) {
		case float64:
			if math.IsNaN(n) || math.IsInf(n, 0) {
				return fail()
			}
		case json.Number:
			if _, err := n.Float64(); err != nil {
				return fail()
			}
		case int, int64, uint64:
		default:
			return fail()
		}
	case "object":
		m, ok := v.(map[string]any)
		if !ok {
			return fail()
		}
		var out []d.Diagnostic
		for k, fld := range f.Fields {
			x, exists := m[k]
			if !exists {
				if fld.Required {
					out = append(out, d.Diagnostic{Path: join(path, k), Code: "REQUIRED", Level: "error"})
				}
				continue
			}
			out = append(out, validate(fld, x, join(path, k), allowRef, checkRef)...)
		}
		for k := range m {
			if _, ok := f.Fields[k]; !ok {
				out = append(out, d.Diagnostic{Path: join(path, k), Code: "UNKNOWN_FIELD", Level: "error"})
			}
		}
		return out
	case "list":
		a, ok := v.([]any)
		if !ok || f.Element == nil {
			return fail()
		}
		var out []d.Diagnostic
		for i, x := range a {
			out = append(out, validate(*f.Element, x, fmt.Sprintf("%s.%d", path, i), allowRef, checkRef)...)
		}
		return out
	default:
		return fail()
	}
	return nil
}
func join(a, b string) string {
	if a == "" {
		return b
	}
	return a + "." + b
}
func redact(f d.Field, v any) any {
	if f.Sensitive {
		return "[redacted]"
	}
	switch x := v.(type) {
	case map[string]any:
		out := map[string]any{}
		for k, val := range x {
			if child, ok := f.Fields[k]; ok {
				out[k] = redact(child, val)
			}
		}
		return out
	case []any:
		out := make([]any, len(x))
		if f.Element == nil {
			return nil
		}
		for i, val := range x {
			out[i] = redact(*f.Element, val)
		}
		return out
	default:
		return v
	}
}
func root(fields map[string]d.Field) d.Field { return d.Field{Type: "object", Fields: fields} }
func splitRef(s string) (string, string, bool) {
	p := strings.Split(s, ".")
	if len(p) != 3 || !d.ValidName(p[0]) || !d.ValidName(p[1]) || !d.ValidName(p[2]) {
		return "", "", false
	}
	return p[0] + "." + p[1], p[2], true
}
func compatible(a, b d.Field) bool {
	if a.Type != b.Type || a.Sensitive || b.Sensitive {
		return false
	}
	if a.Type == "list" {
		return a.Element != nil && b.Element != nil && compatible(*a.Element, *b.Element)
	}
	if a.Type == "object" {
		if len(a.Fields) != len(b.Fields) {
			return false
		}
		for k, v := range a.Fields {
			w, ok := b.Fields[k]
			if !ok || !compatible(v, w) {
				return false
			}
		}
	}
	return true
}

func sensitiveValue(f d.Field, v any) bool {
	if f.Sensitive {
		return v != nil
	}
	switch x := v.(type) {
	case map[string]any:
		for k, y := range x {
			if child, ok := f.Fields[k]; ok && sensitiveValue(child, y) {
				return true
			}
		}
	case []any:
		if f.Element != nil {
			for _, y := range x {
				if sensitiveValue(*f.Element, y) {
					return true
				}
			}
		}
	}
	return false
}
