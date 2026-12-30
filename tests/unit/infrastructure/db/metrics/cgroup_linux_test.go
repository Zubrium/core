//go:build core_test_sources && linux

package metrics

import "testing"

func TestCgroupParsersRequireCompleteDeviceInventory(t *testing.T) {
	devices := map[BlockDevice]struct{}{{8, 1}: {}, {8, 2}: {}}
	valid := "8:1 rbytes=10 wbytes=20 rios=1\n8:2 wbytes=30 rbytes=40\n"
	io, err := parseCgroupIO([]byte(valid), devices)
	if err != nil || io[BlockDevice{8, 1}] != (IOCounters{10, 20}) || io[BlockDevice{8, 2}] != (IOCounters{40, 30}) {
		t.Fatalf("io=%v err=%v", io, err)
	}
	for _, value := range []string{
		"", "8:1 rbytes=1 wbytes=2", "8:1 rbytes=1 wbytes=2\n8:3 rbytes=3 wbytes=4",
		"8:1 rbytes=1 wbytes=2\n8:1 rbytes=3 wbytes=4", "8:1 rbytes=1 rbytes=2 wbytes=3\n8:2 rbytes=1 wbytes=2",
		"8:1 rbytes=1 wbytes=-1\n8:2 rbytes=1 wbytes=2", "8:1 rbytes=1\n8:2 rbytes=1 wbytes=2",
	} {
		if _, err := parseCgroupIO([]byte(value), devices); err == nil {
			t.Fatalf("invalid io.stat accepted: %q", value)
		}
	}
	if n, err := parseCgroupCPU([]byte("usage_usec 123\nuser_usec 100\nsystem_usec 23\n")); err != nil || n != 123 {
		t.Fatalf("cpu=%d err=%v", n, err)
	}
	for _, value := range []string{"", "user_usec 1", "usage_usec 1\nusage_usec 2", "usage_usec -1"} {
		if _, err := parseCgroupCPU([]byte(value)); err == nil {
			t.Fatalf("invalid cpu.stat accepted: %q", value)
		}
	}
}
