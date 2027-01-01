//go:build core_load_harness && core_test_sources

package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestRuntimeProfilesAreExclusiveAndPrivate(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "profiles")
	finish, err := startProfiles(directory)
	if err != nil {
		t.Fatal(err)
	}
	if err := finish(); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"cpu", "heap", "mutex", "block", "goroutine"} {
		info, err := os.Stat(filepath.Join(directory, name+".pprof"))
		if err != nil || info.Size() == 0 || info.Mode().Perm()&0077 != 0 {
			t.Fatalf("invalid profile %s: %v, %v", name, info, err)
		}
	}
	if _, err := startProfiles(directory); err == nil {
		t.Fatal("existing profile directory was accepted")
	}
}
