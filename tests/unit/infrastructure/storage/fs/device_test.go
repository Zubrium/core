//go:build core_test_sources && (linux || darwin)

package fs

import (
	"os"
	"path/filepath"
	"testing"
)

func TestFilesystemDeviceRejectsAliasesAndIdentifiesLocalFilesystem(t *testing.T) {
	root := t.TempDir()
	a, b := filepath.Join(root, "a"), filepath.Join(root, "b")
	for _, p := range []string{a, b} {
		if err := os.Mkdir(p, 0700); err != nil {
			t.Fatal(err)
		}
	}
	first, err := FilesystemDevice(a)
	if err != nil {
		t.Fatal(err)
	}
	second, err := FilesystemDevice(b)
	if err != nil || first != second {
		t.Fatalf("same filesystem: %d %d %v", first, second, err)
	}
	alias := filepath.Join(root, "alias")
	if err := os.Symlink(a, alias); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{alias, filepath.Join(root, "missing"), "/", "relative", a + "/.."} {
		if _, err := FilesystemDevice(path); err == nil {
			t.Errorf("accepted %q", path)
		}
	}
}
