package metrics

import "time"

// BlockDevice is a Linux block device's major/minor number. The operator must
// establish its physical identity and avoid counting stacked devices twice.
type BlockDevice struct{ Major, Minor uint32 }

type IOCounters struct{ ReadBytes, WriteBytes uint64 }

// CgroupSample contains hierarchical cgroup v2 counters. MemoryBytes is an
// endpoint gauge including charged cache, not an interval average.
type CgroupSample struct {
	Identity             string
	From, To             time.Time
	CPUUsec, MemoryBytes uint64
	IO                   map[BlockDevice]IOCounters
}

type IORate struct{ ReadBytesPerSecond, WriteBytesPerSecond float64 }

type CgroupDelta struct {
	From, To            time.Time
	CPUSecondsPerSecond float64
	MemoryBytesAtEnd    uint64
	IO                  map[BlockDevice]IORate
}

// CgroupRates rejects replaced groups, missing devices and counter resets.
// It does not establish physical independence or partition attribution.
func CgroupRates(a, b CgroupSample) (CgroupDelta, error) {
	if a.Identity == "" || a.Identity != b.Identity || a.From.IsZero() || a.To.Before(a.From) ||
		b.To.Before(b.From) || !b.From.After(a.To) || b.CPUUsec < a.CPUUsec ||
		len(a.IO) == 0 || len(a.IO) != len(b.IO) {
		return CgroupDelta{}, ErrUnavailable
	}
	seconds := b.To.Sub(a.To).Seconds()
	if seconds <= 0 {
		return CgroupDelta{}, ErrUnavailable
	}
	out := CgroupDelta{From: a.To, To: b.To, CPUSecondsPerSecond: float64(b.CPUUsec-a.CPUUsec) / 1e6 / seconds,
		MemoryBytesAtEnd: b.MemoryBytes, IO: make(map[BlockDevice]IORate, len(a.IO))}
	for device, first := range a.IO {
		last, ok := b.IO[device]
		if !ok || last.ReadBytes < first.ReadBytes || last.WriteBytes < first.WriteBytes {
			return CgroupDelta{}, ErrUnavailable
		}
		out.IO[device] = IORate{float64(last.ReadBytes-first.ReadBytes) / seconds, float64(last.WriteBytes-first.WriteBytes) / seconds}
	}
	return out, nil
}
