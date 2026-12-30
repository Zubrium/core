//go:build core_test_sources

package metrics

import (
	"testing"
	"time"
)

func TestCgroupRatesRejectsInvalidCounters(t *testing.T) {
	now := time.Now()
	device := BlockDevice{8, 1}
	a := CgroupSample{Identity: "boot:1:2", From: now, To: now.Add(time.Millisecond), CPUUsec: 1000000,
		MemoryBytes: 10, IO: map[BlockDevice]IOCounters{device: {ReadBytes: 10, WriteBytes: 20}}}
	b := CgroupSample{Identity: a.Identity, From: now.Add(time.Second), To: now.Add(time.Second + time.Millisecond), CPUUsec: 2000000,
		MemoryBytes: 100, IO: map[BlockDevice]IOCounters{device: {ReadBytes: 30, WriteBytes: 50}}}
	d, err := CgroupRates(a, b)
	if err != nil || d.CPUSecondsPerSecond != 1 || d.MemoryBytesAtEnd != 100 || d.IO[device] != (IORate{20, 30}) {
		t.Fatalf("delta=%+v err=%v", d, err)
	}
	for name, mutate := range map[string]func(*CgroupSample){
		"identity":         func(s *CgroupSample) { s.Identity = "replacement" },
		"cpu reset":        func(s *CgroupSample) { s.CPUUsec = 0 },
		"io reset":         func(s *CgroupSample) { s.IO[device] = IOCounters{9, 50} },
		"missing device":   func(s *CgroupSample) { delete(s.IO, device) },
		"different device": func(s *CgroupSample) { delete(s.IO, device); s.IO[BlockDevice{8, 2}] = IOCounters{} },
		"overlap":          func(s *CgroupSample) { s.From = a.To },
	} {
		t.Run(name, func(t *testing.T) {
			bad := b
			bad.IO = map[BlockDevice]IOCounters{device: b.IO[device]}
			mutate(&bad)
			if _, err := CgroupRates(a, bad); err == nil {
				t.Fatal("invalid sample accepted")
			}
		})
	}
}
