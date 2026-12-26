// Command schema-projector writes a temporary Atlas HCL projection of Core's
// logical schema. The output directory must be new and outside migrations/.
package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/hclsyntax"
	"github.com/hashicorp/hcl/v2/hclwrite"
)

var groups = map[string]bool{"access": true, "files": true, "uploads": true, "file_index": true, "data": true, "coordination": true, "core": true}
var columnAttrs = map[string]bool{"type": true, "null": true, "default": true, "charset": true, "collate": true}
var constraintBlocks = map[string]bool{"primary_key": true, "index": true, "foreign_key": true, "check": true, "unique": true}
var dialects = map[string]bool{"postgres": true, "sqlite": true, "mariadb": true}

func main() {
	schema := flag.String("schema", "migrations/schema", "logical schema directory")
	dialect := flag.String("dialect", "", "postgres, sqlite or mariadb")
	out := flag.String("out", "", "new output directory outside migrations")
	flag.Parse()
	if err := project(*schema, *dialect, *out); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func project(schema, dialect, out string) error {
	if !dialects[dialect] || out == "" {
		return fmt.Errorf("explicit dialect and output directory are required")
	}
	source, err := filepath.Abs(schema)
	if err != nil {
		return err
	}
	dest, err := filepath.Abs(out)
	if err != nil {
		return err
	}
	migrationRoot := filepath.Dir(source)
	if dest == source || strings.HasPrefix(dest, source+string(filepath.Separator)) ||
		(filepath.Base(migrationRoot) == "migrations" && strings.HasPrefix(dest, migrationRoot+string(filepath.Separator))) {
		return fmt.Errorf("output must be outside migrations")
	}
	if _, err := os.Lstat(dest); !os.IsNotExist(err) {
		return fmt.Errorf("output directory must not exist")
	}
	files, err := filepath.Glob(filepath.Join(source, "*.hcl"))
	if err != nil {
		return err
	}
	if len(files) != len(groups) {
		return fmt.Errorf("incomplete schema group set")
	}
	var output strings.Builder
	if dialect == "postgres" {
		output.WriteString("schema \"public\" {}\n")
	}
	if dialect == "sqlite" {
		output.WriteString("schema \"main\" {}\n")
	}
	if dialect == "mariadb" {
		output.WriteString("schema \"core\" {\n charset = \"utf8mb4\"\n collate = \"utf8mb4_bin\"\n}\n")
	}
	seen := map[string]bool{}
	for _, file := range files {
		group := strings.TrimSuffix(filepath.Base(file), ".hcl")
		if !groups[group] {
			return fmt.Errorf("unknown schema group %q", group)
		}
		src, err := os.ReadFile(file)
		if err != nil {
			return err
		}
		f, diags := hclsyntax.ParseConfig(src, file, hcl.InitialPos)
		if diags.HasErrors() {
			return fmt.Errorf("%s", diags.Error())
		}
		body := f.Body.(*hclsyntax.Body)
		if len(body.Attributes) != 0 {
			return fmt.Errorf("unexpected group attributes in %s", file)
		}
		hasGroup := false
		for _, table := range body.Blocks {
			if table.Type != "table" || len(table.Labels) != 1 || len(table.Body.Attributes) != 0 {
				return fmt.Errorf("invalid table in %s", file)
			}
			name := table.Labels[0]
			key := group + "." + name
			if seen[key] {
				return fmt.Errorf("duplicate table %s", key)
			}
			seen[key] = true
			var variant *hclsyntax.Block
			for _, b := range table.Body.Blocks {
				if b.Type == "column" {
					continue
				}
				if !dialects[b.Type] || len(b.Labels) != 0 || len(b.Body.Attributes) != 0 {
					return fmt.Errorf("unknown table block %s in %s", b.Type, key)
				}
				if b.Type == dialect {
					if variant != nil {
						return fmt.Errorf("duplicate dialect in %s", key)
					}
					variant = b
				}
			}
			if variant == nil {
				continue
			}
			hasGroup = true
			physical := name
			namespace := group
			if dialect != "postgres" {
				physical = group + "_" + name
				namespace = "main"
				if dialect == "mariadb" {
					namespace = "core"
				}
			}
			fmt.Fprintf(&output, "table %q {\n schema = schema.%s\n", physical, namespace)
			columns := map[string]bool{}
			for _, column := range table.Body.Blocks {
				if column.Type != "column" {
					continue
				}
				if len(column.Labels) != 1 || columns[column.Labels[0]] {
					return fmt.Errorf("invalid column in %s", key)
				}
				columns[column.Labels[0]] = true
				attrs := map[string]string{}
				if err := readAttrs(column.Body, src, attrs); err != nil {
					return fmt.Errorf("%s: %w", key, err)
				}
				present := len(attrs) > 0
				seenDialect := map[string]bool{}
				for _, b := range column.Body.Blocks {
					if !dialects[b.Type] || len(b.Labels) != 0 || len(b.Body.Blocks) != 0 || seenDialect[b.Type] {
						return fmt.Errorf("invalid column dialect in %s", key)
					}
					seenDialect[b.Type] = true
					if b.Type == dialect {
						present = true
						if err := readAttrs(b.Body, src, attrs); err != nil {
							return err
						}
					}
				}
				if !present {
					continue
				}
				if _, ok := attrs["type"]; !ok {
					return fmt.Errorf("column %s.%s has no type", key, column.Labels[0])
				}
				if _, ok := attrs["null"]; !ok {
					return fmt.Errorf("column %s.%s has no nullability", key, column.Labels[0])
				}
				fmt.Fprintf(&output, " column %q {\n", column.Labels[0])
				names := make([]string, 0, len(attrs))
				for n := range attrs {
					names = append(names, n)
				}
				sort.Strings(names)
				for _, n := range names {
					fmt.Fprintf(&output, "  %s = %s\n", n, attrs[n])
				}
				output.WriteString(" }\n")
			}
			for _, b := range variant.Body.Blocks {
				if !constraintBlocks[b.Type] {
					return fmt.Errorf("unknown constraint %s in %s", b.Type, key)
				}
				output.Write(b.Range().SliceBytes(src))
				output.WriteByte('\n')
			}
			output.WriteString("}\n")
		}
		if dialect == "postgres" && hasGroup {
			fmt.Fprintf(&output, "schema %q {}\n", group)
		}
	}
	if err := os.Mkdir(dest, 0700); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dest, "schema.hcl"), hclwrite.Format([]byte(output.String())), 0600)
}

// Logical attributes store native expressions as strings. Parse each expression
// before emitting it so malformed source cannot silently alter the projection.
func readAttrs(body *hclsyntax.Body, src []byte, out map[string]string) error {
	for name, attr := range body.Attributes {
		if !columnAttrs[name] {
			return fmt.Errorf("unknown column attribute %q", name)
		}
		value, diags := attr.Expr.Value(nil)
		if diags.HasErrors() || !value.IsKnown() || value.IsNull() {
			return fmt.Errorf("invalid %s", name)
		}
		raw := value.AsString()
		_, diags = hclsyntax.ParseExpression([]byte(raw), "expression", hcl.InitialPos)
		if diags.HasErrors() {
			return fmt.Errorf("invalid expression for %s", name)
		}
		if _, ok := out[name]; ok {
			return fmt.Errorf("duplicate attribute %q", name)
		}
		out[name] = raw
	}
	return nil
}
