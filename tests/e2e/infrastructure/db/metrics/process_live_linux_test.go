//go:build core_test_sources && linux

package metrics

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

func TestLinuxProcessSamplerAgainstGetrusage(t *testing.T) {
	s, err := NewProcessSampler(os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	first, err := s.Sample()
	if err != nil {
		t.Fatal(err)
	}
	var before syscall.Rusage
	if err = syscall.Getrusage(syscall.RUSAGE_SELF, &before); err != nil {
		t.Fatal(err)
	}
	data := make([]byte, 1<<20)
	path := filepath.Join(t.TempDir(), "sample")
	if err = os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	until := time.Now().Add(150 * time.Millisecond)
	for time.Now().Before(until) {
	}
	var after syscall.Rusage
	if err = syscall.Getrusage(syscall.RUSAGE_SELF, &after); err != nil {
		t.Fatal(err)
	}
	last, err := s.Sample()
	if err != nil {
		t.Fatal(err)
	}
	delta, err := Delta(first, last)
	if err != nil || delta.CPUSecondsPerSecond <= 0 || last.ResidentBytes == 0 {
		t.Fatalf("sample=%+v delta=%+v err=%v", last, delta, err)
	}
	seconds := func(r syscall.Rusage) float64 {
		return float64(r.Utime.Sec+r.Stime.Sec) + float64(r.Utime.Usec+r.Stime.Usec)/1e6
	}
	observed := last.CPUSeconds - first.CPUSeconds
	reference := seconds(after) - seconds(before)
	// procfs CPU ticks have finite resolution and the intervals differ.
	if observed < reference-0.05 || observed > reference+0.15 {
		t.Fatalf("proc CPU %f, getrusage %f", observed, reference)
	}
	t.Logf("CPU delta %.3fs, getrusage %.3fs, RSS %d bytes, IO read %d write %d", observed, reference, last.ResidentBytes, last.ReadBytes-first.ReadBytes, last.WriteBytes-first.WriteBytes)
}
