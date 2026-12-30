//go:build core_test_sources && linux

package metrics

import (
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestLinuxCgroupSamplerLive(t *testing.T) {
	const root = "/sys/fs/cgroup"
	for _, name := range []string{"cpu.stat", "memory.current", "io.stat"} {
		if _, err := os.Stat(root + "/" + name); err != nil {
			t.Skipf("cgroup v2 controller %s unavailable in this environment", name)
		}
	}
	data, err := os.ReadFile(root + "/io.stat")
	if err != nil || len(strings.TrimSpace(string(data))) == 0 {
		t.Skip("cgroup v2 I/O controller unavailable in this environment")
	}
	var devices []BlockDevice
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			t.Fatal("empty device entry")
		}
		major, minor, ok := strings.Cut(fields[0], ":")
		ma, e1 := strconv.ParseUint(major, 10, 32)
		mi, e2 := strconv.ParseUint(minor, 10, 32)
		if !ok || e1 != nil || e2 != nil {
			t.Fatal("invalid device entry")
		}
		devices = append(devices, BlockDevice{uint32(ma), uint32(mi)})
	}
	sampler, err := NewCgroupSampler(root, devices)
	if err != nil {
		t.Fatal(err)
	}
	first, err := sampler.Sample()
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(100 * time.Millisecond)
	for time.Now().Before(deadline) {
	}
	last, err := sampler.Sample()
	if err != nil {
		t.Fatal(err)
	}
	delta, err := CgroupRates(first, last)
	if err != nil || len(delta.IO) != len(devices) || delta.MemoryBytesAtEnd == 0 {
		t.Fatalf("delta=%+v err=%v", delta, err)
	}
	t.Logf("cgroup devices=%d cpu=%.3f seconds/s memory=%d bytes", len(delta.IO), delta.CPUSecondsPerSecond, delta.MemoryBytesAtEnd)
}
