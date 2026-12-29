//go:build ignore

// Compare the Core presentation symbols referenced by a CDN checkout with
// the candidate Core API. Run with go run this-file.go -cdn DIR -core DIR.
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"go/ast"
	"go/importer"
	"go/parser"
	"go/token"
	"go/types"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

const old = "github.com/Zubrium/core/v2"
const next = "github.com/Zubrium/core/v3"

type pkgInfo struct {
	ImportPath, Export, Name string
}

type usage struct {
	path, name string
	locations  []string
}

func load(dir, prefix string) (map[string]*types.Package, error) {
	cmd := exec.Command("go", "list", "-mod=readonly", "-export", "-deps", "-json", prefix, prefix+"/presentation")
	cmd.Dir = dir
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("go list in %s: %w: %s", dir, err, stderr.String())
	}
	files := map[string]string{}
	d := json.NewDecoder(bytes.NewReader(out))
	for {
		var p pkgInfo
		if err := d.Decode(&p); err == io.EOF {
			break
		} else if err != nil {
			return nil, err
		}
		files[p.ImportPath] = p.Export
	}
	imp := importer.ForCompiler(token.NewFileSet(), "gc", func(path string) (io.ReadCloser, error) {
		name, ok := files[path]
		if !ok || name == "" {
			return nil, fmt.Errorf("missing export data for %s", path)
		}
		return os.Open(name)
	})
	result := map[string]*types.Package{}
	for _, path := range []string{prefix, prefix + "/presentation"} {
		p, err := imp.Import(path)
		if err != nil {
			return nil, err
		}
		result[path] = p
	}
	return result, nil
}

func scan(root string) ([]usage, error) {
	found := map[string]*usage{}
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			if path != root && (strings.HasPrefix(entry.Name(), ".") || entry.Name() == "node_modules" || entry.Name() == "vendor") {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") {
			return nil
		}
		fset := token.NewFileSet()
		f, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			return err
		}
		aliases := map[string]string{}
		for _, imp := range f.Imports {
			p, err := strconv.Unquote(imp.Path.Value)
			if err != nil || (p != old && p != old+"/presentation") {
				continue
			}
			alias := "core"
			if p == old+"/presentation" {
				alias = "presentation"
			}
			if imp.Name != nil {
				alias = imp.Name.Name
			}
			aliases[alias] = p
		}
		ast.Inspect(f, func(n ast.Node) bool {
			s, ok := n.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			id, ok := s.X.(*ast.Ident)
			if !ok || id.Obj != nil {
				return true
			}
			p, ok := aliases[id.Name]
			if !ok {
				return true
			}
			key := p + "." + s.Sel.Name
			if found[key] == nil {
				found[key] = &usage{path: p, name: s.Sel.Name}
			}
			rel, _ := filepath.Rel(root, path)
			found[key].locations = append(found[key].locations, fmt.Sprintf("%s:%d", rel, fset.Position(s.Pos()).Line))
			return true
		})
		return nil
	})
	if err != nil {
		return nil, err
	}
	out := make([]usage, 0, len(found))
	for _, v := range found {
		out = append(out, *v)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].path+"."+out[i].name < out[j].path+"."+out[j].name
	})
	return out, nil
}

func describe(obj types.Object) string {
	if obj == nil {
		return ""
	}
	q := func(p *types.Package) string {
		path := p.Path()
		if path == old || strings.HasPrefix(path, old+"/") {
			return "core" + strings.TrimPrefix(path, old)
		}
		if path == next || strings.HasPrefix(path, next+"/") {
			return "core" + strings.TrimPrefix(path, next)
		}
		return path
	}
	switch o := obj.(type) {
	case *types.TypeName:
		// Compare underlying shapes and exported method sets as well as names.
		t := types.Unalias(o.Type())
		s := types.TypeString(t.Underlying(), q)
		for _, typ := range []types.Type{t, types.NewPointer(t)} {
			ms := types.NewMethodSet(typ)
			for i := 0; i < ms.Len(); i++ {
				m := ms.At(i).Obj()
				if m.Exported() {
					s += "\n" + m.Name() + ":" + types.TypeString(m.Type(), q)
				}
			}
		}
		return s
	case *types.Const:
		return types.TypeString(o.Type(), q) + "=" + o.Val().ExactString()
	default:
		return types.TypeString(obj.Type(), q)
	}
}

func main() {
	cdn := flag.String("cdn", "", "CDN checkout containing go.work")
	core := flag.String("core", "", "Core v3 checkout")
	details := flag.String("details", "", "print the old and new descriptions for one changed symbol to stderr")
	flag.Parse()
	if *cdn == "" || *core == "" {
		flag.Usage()
		os.Exit(2)
	}
	fail := func(err error) { fmt.Fprintln(os.Stderr, err); os.Exit(1) }
	uses, err := scan(*cdn)
	if err != nil {
		fail(err)
	}
	a, err := load(filepath.Join(*cdn, "main"), old)
	if err != nil {
		fail(err)
	}
	b, err := load(*core, next)
	if err != nil {
		fail(err)
	}
	counts := map[string]int{}
	fmt.Println("| Symbol | Classification | References | First location |")
	fmt.Println("|---|---|---:|---|")
	for _, use := range uses {
		before := a[use.path].Scope().Lookup(use.name)
		after := b[strings.Replace(use.path, old, next, 1)].Scope().Lookup(use.name)
		state := "unchanged"
		if before == nil {
			state = "unresolved in v2"
		} else if after == nil {
			state = "missing in v3"
		} else if describe(before) != describe(after) {
			state = "changed"
		}
		if state == "changed" && *details == use.name {
			fmt.Fprintf(os.Stderr, "%s\n--- v2 ---\n%s\n--- v3 ---\n%s\n", use.name, describe(before), describe(after))
		}
		counts[state]++
		fmt.Printf("| %s.%s | %s | %d | %s |\n", strings.TrimPrefix(use.path, old+"/"), use.name, state, len(use.locations), use.locations[0])
	}
	fmt.Fprintf(os.Stderr, "symbols=%d classifications=%v\n", len(uses), counts)
}
