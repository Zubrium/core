//go:build core_test_sources

package lib_test

import (
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"

	platform "github.com/Zubrium/core/v3/presentation/lib"
)

func TestPublicCoreFacadeProvidesAccessAndGenericCoordinatorContracts(t *testing.T) {
	var _ interface {
		GroupAuthorization() platform.GroupAuthorizationCapability
		StagedFiles() platform.StagedFilesCapability
	} = (*platform.Runtime)(nil)
	registry := platform.NewRuntimeRegistry()
	if registry == nil {
		t.Fatal("runtime registry is nil")
	}
	var operation platform.OperationRef = platform.OperationRef{ClassID: "media-pool", ID: "derivative", Version: 1}
	if operation.ClassID != "media-pool" || platform.TaskKindOperation != "operation" {
		t.Fatal("generic operation task contract is unavailable through the Core facade")
	}
	if !platform.ValidAccessGroupKey("editorial") || platform.AccessLevelWrite != 2 || platform.AccessActionWrite == "" {
		t.Fatal("Core access contracts are not available through its public facade")
	}
}

func TestCoreDoesNotDependOnConcreteEnginesOrWorkers(t *testing.T) {
	base := coreQARoot(t)
	moduleFile, err := os.ReadFile(filepath.Join(base, "go.mod"))
	if err != nil {
		t.Fatal(err)
	}
	for _, required := range moduleRequirePaths(moduleFile) {
		for _, forbidden := range []string{"github.com/Zubrium/cdn/engines/", "github.com/Zubrium/cdn/workers/"} {
			if strings.HasPrefix(required, forbidden) {
				t.Errorf("Core module directly requires a concrete component package %q", required)
			}
		}
	}
	err = filepath.WalkDir(base, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		// Test harnesses and support packages may import the public facade.
		// They are not Core implementation dependencies.
		if skipNonCoreDirectory(base, path, entry) || entry.IsDir() && path == filepath.Join(base, "tests") {
			return filepath.SkipDir
		}
		if entry.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.ImportsOnly)
		if err != nil {
			return err
		}
		source, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if strings.Contains(string(source), "Loader") || strings.Contains(string(source), "loader") {
			t.Errorf("Core source %s names a concrete consuming module; keep its contract generic", path)
		}
		for _, imported := range file.Imports {
			value := strings.Trim(imported.Path.Value, "\"")
			for _, forbidden := range []string{
				"github.com/Zubrium/cdn/engines",
				"github.com/Zubrium/cdn/workers",
			} {
				if value == forbidden || strings.HasPrefix(value, forbidden+"/") {
					t.Errorf("Core implementation %s imports concrete component package %s", path, value)
				}
			}
		}
		if strings.HasPrefix(filepath.Clean(path), filepath.Join(base, "presentation")) {
			for _, forbidden := range []string{"LoaderIdentityCapability", "LoaderFilesCapability", "LoaderIdentity()", "LoaderFiles()"} {
				if strings.Contains(string(source), forbidden) {
					t.Errorf("Core public API exposes concrete Loader contract %q in %s", forbidden, path)
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("inspect Core implementation: %v", err)
	}
}

func TestCoreLayersLiveDirectlyUnderModuleRoot(t *testing.T) {
	coreRoot := coreQARoot(t)
	for _, layer := range []string{"domain", "application", "infrastructure", "presentation"} {
		info, err := os.Stat(filepath.Join(coreRoot, layer))
		if err != nil || !info.IsDir() {
			t.Errorf("Core layer %q must be a directory directly under core: %v", layer, err)
		}
	}
	err := filepath.WalkDir(coreRoot, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if skipNonCoreDirectory(coreRoot, path, entry) {
			return filepath.SkipDir
		}
		if entry.IsDir() && entry.Name() == "internal" {
			t.Errorf("Core layers must stay directly in core; internal directory found at %s", path)
			return filepath.SkipDir
		}
		return nil
	})
	if err != nil {
		t.Fatalf("inspect Core layer paths: %v", err)
	}
}

func TestCoreLayerImportsFollowDependencyDirection(t *testing.T) {
	coreRoot := coreQARoot(t)
	modulePath := "github.com/Zubrium/core/v3/"
	err := filepath.WalkDir(coreRoot, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if skipNonCoreDirectory(coreRoot, path, entry) || entry.IsDir() && path == filepath.Join(coreRoot, "tests") {
			return filepath.SkipDir
		}
		if entry.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		relative, err := filepath.Rel(coreRoot, path)
		if err != nil {
			return err
		}
		relative = filepath.ToSlash(relative)
		from := strings.SplitN(relative, "/", 2)[0]
		if strings.HasPrefix(relative, "docs/examples/") {
			// These are consumer examples, even though their sources live in docs.
			from = "examples"
		}
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.ImportsOnly)
		if err != nil {
			return err
		}
		for _, imported := range file.Imports {
			value := strings.Trim(imported.Path.Value, "\\\"")
			if strings.HasPrefix(relative, "infrastructure/db/repositories/") {
				for _, driver := range []string{"github.com/jackc/", "gorm.io/", "modernc.org/sqlite", "github.com/go-sql-driver/"} {
					if strings.HasPrefix(value, driver) {
						t.Errorf("repository %s imports driver %s", relative, value)
					}
				}
			}
			if !strings.HasPrefix(value, modulePath) {
				continue
			}
			dependency := strings.TrimPrefix(value, modulePath)
			if strings.HasPrefix(relative, "infrastructure/db/repositories/") && strings.HasPrefix(dependency, "infrastructure/db/") {
				t.Errorf("shared repository %s depends on %s", relative, dependency)
			}
			if strings.HasPrefix(relative, "infrastructure/db/adapters/") {
				parts := strings.Split(relative, "/")
				if strings.HasPrefix(dependency, "infrastructure/db/adapters/") && (len(parts) < 5 || strings.Split(dependency, "/")[3] != parts[3]) {
					t.Errorf("dialects must not depend on each other: %s imports %s", relative, dependency)
				}
				if dependency == "infrastructure/db/repositories" || dependency == "infrastructure/db/transfer" {
					t.Errorf("adapter %s depends on %s", relative, dependency)
				}
			}
			if strings.HasPrefix(relative, "presentation/lib/") && strings.Count(relative, "/") == 2 && !strings.HasPrefix(dependency, "presentation/") {
				t.Errorf("public facade %s bypasses presentation packages: %s", relative, dependency)
			}
			to := strings.SplitN(strings.TrimPrefix(value, modulePath), "/", 2)[0]
			if !coreLayerImportAllowed(from, to) {
				t.Errorf("Core %s package %s imports outward layer %s", from, path, to)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("inspect Core layer imports: %v", err)
	}
}

func TestCoreLayerImportPolicyRejectsOutwardDependencies(t *testing.T) {
	for _, pair := range [][2]string{
		{"domain", "application"},
		{"application", "infrastructure"},
		{"infrastructure", "presentation"},
		{"examples", "infrastructure"},
	} {
		if coreLayerImportAllowed(pair[0], pair[1]) {
			t.Errorf("Core import %s -> %s must be rejected", pair[0], pair[1])
		}
	}
}

// moduleRequirePaths reads only require directives. A replace directive is a
// workspace-local build mapping, not a module dependency, and must not make
// this contract test fail.
func moduleRequirePaths(moduleFile []byte) []string {
	var paths []string
	inRequire, inReplace := false, false
	for _, raw := range strings.Split(string(moduleFile), "\n") {
		line := strings.TrimSpace(strings.SplitN(raw, "//", 2)[0])
		if line == "" {
			continue
		}
		fields := strings.Fields(line)
		if inReplace {
			if fields[0] == ")" {
				inReplace = false
			}
			continue
		}
		if inRequire {
			if fields[0] == ")" {
				inRequire = false
				continue
			}
			if len(fields) >= 2 {
				paths = append(paths, strings.Trim(fields[0], `"`))
			}
			continue
		}
		if fields[0] == "replace" {
			if len(fields) > 1 && fields[1] == "(" {
				inReplace = true
			}
			continue
		}
		if fields[0] == "require" {
			if len(fields) > 1 && fields[1] == "(" {
				inRequire = true
				continue
			}
			if len(fields) >= 2 {
				paths = append(paths, strings.Trim(fields[1], `"`))
			}
		}
	}
	return paths
}

func coreLayerImportAllowed(from, to string) bool {
	allowed := map[string]map[string]bool{
		"cmd": {"presentation": true},
		// Consumer examples use the public facade like external applications.
		"examples":       {"presentation": true},
		"domain":         {"domain": true},
		"application":    {"domain": true, "application": true},
		"infrastructure": {"domain": true, "application": true, "infrastructure": true, "migrations": true},
		"presentation":   {"domain": true, "application": true, "infrastructure": true, "presentation": true},
	}
	return allowed[from][to]
}

// Generated dependency trees are outside the Core source architecture.
func skipNonCoreDirectory(root, path string, entry os.DirEntry) bool {
	return entry.IsDir() && path != root &&
		(entry.Name() == "node_modules" || path == filepath.Join(root, ".git"))
}

func coreQARoot(t *testing.T) string {
	t.Helper()
	current, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	return filepath.Clean(filepath.Join(current, "..", ".."))
}
