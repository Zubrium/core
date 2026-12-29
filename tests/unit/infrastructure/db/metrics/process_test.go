//go:build core_test_sources

package metrics

import (
	"math"
	"testing"
	"time"
)

func TestProcessDeltaRejectsInvalidCounters(t *testing.T) {
	now := time.Now()
	a := ProcessSample{Identity: "boot:1:2", From: now, To: now.Add(time.Millisecond), CPUSeconds: 1, ReadBytes: 10, WriteBytes: 20}
	b := ProcessSample{Identity: a.Identity, From: now.Add(time.Second), To: now.Add(time.Second + time.Millisecond),
		CPUSeconds: 2, ReadBytes: 30, WriteBytes: 40, ResidentBytes: 100}
	d, err := Delta(a, b)
	if err != nil || d.CPUSecondsPerSecond != 1 || d.ReadBytesPerSecond != 20 || d.WriteBytesPerSecond != 20 || d.ResidentBytesAtEnd != 100 {
		t.Fatalf("delta=%+v err=%v", d, err)
	}
	for name, mutate := range map[string]func(*ProcessSample){
		"identity":  func(p *ProcessSample) { p.Identity = "other" },
		"cpu reset": func(p *ProcessSample) { p.CPUSeconds = 0 },
		"nan":       func(p *ProcessSample) { p.CPUSeconds = math.NaN() },
		"infinity":  func(p *ProcessSample) { p.CPUSeconds = math.Inf(1) },
		"io reset":  func(p *ProcessSample) { p.ReadBytes = 0 },
		"overlap":   func(p *ProcessSample) { p.From = a.To },
	} {
		t.Run(name, func(t *testing.T) {
			bad := b
			mutate(&bad)
			if _, err := Delta(a, bad); err == nil {
				t.Fatal("invalid delta accepted")
			}
		})
	}
}
