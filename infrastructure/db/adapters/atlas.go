package adapters

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"ariga.io/atlas/sql/migrate"
	"github.com/Zubrium/core/v2"
)

var migrationFiles = core.MigrationAssets()

var ErrDirtyDatabase = errors.New("refusing a database that is not a clean Core database")

const AtlasVersion = "v1.3.0"
const BaselineVersion = "001"

// SchemaFormatID identifies the clean-install format shared by all dialects.
const SchemaFormatID = "zubrium-core/1"

func IsPinnedAtlasVersion(output string) bool {
	firstLine, _, _ := strings.Cut(strings.TrimSpace(output), "\n")
	fields := strings.Fields(firstLine)
	return (len(fields) == 3 || len(fields) == 4) && fields[0] == "atlas" && fields[len(fields)-2] == "version" && fields[len(fields)-1] == AtlasVersion && (len(fields) == 3 || fields[1] == "community")
}

func LoadAtlasMigrationDir(directory string) (migrate.Dir, error) {
	entries, err := fs.ReadDir(migrationFiles, directory)
	if err != nil {
		return nil, fmt.Errorf("read embedded Atlas migration directory %q: %w", directory, err)
	}
	dir := &migrate.MemDir{}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		contents, err := fs.ReadFile(migrationFiles, directory+"/"+entry.Name())
		if err != nil {
			return nil, fmt.Errorf("read Atlas migration %s: %w", entry.Name(), err)
		}
		if err := dir.WriteFile(entry.Name(), contents); err != nil {
			return nil, fmt.Errorf("load Atlas migration %s: %w", entry.Name(), err)
		}
	}
	return dir, nil
}

// validAtlasRevision checks the recorded hash against the embedded history.
func ValidAtlasRevision(dialect, version, hash string) bool {
	dir, err := LoadAtlasMigrationDir("history/" + dialect)
	if err != nil || migrate.Validate(dir) != nil {
		return false
	}
	files, err := dir.Files()
	if err != nil {
		return false
	}
	sums, err := dir.Checksum()
	if err != nil {
		return false
	}
	for _, file := range files {
		if file.Version() == version {
			expected, err := sums.SumByName(file.Name())
			return err == nil && strings.TrimPrefix(hash, "h1:") == strings.TrimPrefix(expected, "h1:")
		}
	}
	return false
}

func KnownAtlasVersion(dialect, version string) bool {
	dir, err := LoadAtlasMigrationDir("history/" + dialect)
	if err != nil || migrate.Validate(dir) != nil {
		return false
	}
	files, err := dir.Files()
	if err != nil {
		return false
	}
	for _, file := range files {
		if file.Version() == version {
			return true
		}
	}
	return false
}

func StageAtlasFiles(dialect string) (string, func(), error) {
	if dialect != "postgres" && dialect != "mariadb" {
		return "", nil, errors.New("unsupported Atlas staging dialect")
	}
	stage, err := os.MkdirTemp("", "zubrium-core-atlas-")
	if err != nil {
		return "", nil, fmt.Errorf("create private Atlas staging directory: %w", err)
	}
	cleanup := func() { _ = os.RemoveAll(stage) }
	if err := os.Chmod(stage, 0o700); err != nil {
		cleanup()
		return "", nil, fmt.Errorf("secure Atlas staging directory: %w", err)
	}
	directory := filepath.Join(stage, "history", dialect)
	if err := os.MkdirAll(directory, 0o700); err != nil {
		cleanup()
		return "", nil, fmt.Errorf("create staged Atlas migration directory: %w", err)
	}
	entries, err := fs.ReadDir(migrationFiles, "history/"+dialect)
	if err != nil {
		cleanup()
		return "", nil, fmt.Errorf("read embedded Atlas migrations: %w", err)
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if name != "atlas.sum" && !strings.HasSuffix(name, ".sql") {
			continue
		}
		contents, err := fs.ReadFile(migrationFiles, "history/"+dialect+"/"+name)
		if err != nil {
			cleanup()
			return "", nil, fmt.Errorf("read embedded Atlas file %s: %w", name, err)
		}
		if err := os.WriteFile(filepath.Join(directory, name), contents, 0o600); err != nil {
			cleanup()
			return "", nil, fmt.Errorf("stage Atlas file %s: %w", name, err)
		}
	}
	config, err := fs.ReadFile(migrationFiles, "atlas.hcl")
	if err != nil {
		cleanup()
		return "", nil, fmt.Errorf("read embedded Atlas config: %w", err)
	}
	if err := os.WriteFile(filepath.Join(stage, "atlas.hcl"), config, 0o600); err != nil {
		cleanup()
		return "", nil, fmt.Errorf("stage Atlas config: %w", err)
	}
	return stage, cleanup, nil
}

type AtlasEnvironmentConfig struct {
	MigrationDatabaseURL string
}

func AtlasEnvironment(config AtlasEnvironmentConfig) []string {
	var env []string
	for _, key := range []string{"PATH", "HOME", "TMPDIR", "SSL_CERT_FILE", "SSL_CERT_DIR"} {
		if value := os.Getenv(key); value != "" {
			env = append(env, key+"="+value)
		}
	}
	return append(env,
		"ATLAS_NO_UPDATE_NOTIFIER=true",
		"ZUBRIUM_CORE_MIGRATION_DATABASE_URL="+config.MigrationDatabaseURL,
	)
}

func ExitCode(err error) int {
	var exitError *exec.ExitError
	if errors.As(err, &exitError) {
		return exitError.ExitCode()
	}
	return -1
}

func MigrationFiles() fs.FS { return migrationFiles }
