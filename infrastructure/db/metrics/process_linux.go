package metrics

import (
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// ProcessSampler reads Linux procfs counters for a specific process. The
// process must be in the same PID namespace as the sampler.
type ProcessSampler struct {
	pid   int
	ticks uint64
	boot  string
}

func readProc(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, ErrUnavailable
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, (1<<20)+1))
	if err != nil || len(b) > 1<<20 {
		return nil, ErrUnavailable
	}
	return b, nil
}

func clockTicks() (uint64, error) {
	b, err := readProc("/proc/self/auxv")
	if err != nil {
		return 0, err
	}
	word := strconv.IntSize / 8
	if len(b)%(word*2) != 0 {
		return 0, ErrUnavailable
	}
	number := func(b []byte) uint64 {
		if word == 8 {
			return binary.NativeEndian.Uint64(b)
		}
		return uint64(binary.NativeEndian.Uint32(b))
	}
	for i := 0; i < len(b); i += word * 2 {
		key, value := number(b[i:]), number(b[i+word:])
		if key == 17 && value > 0 {
			return value, nil
		} // AT_CLKTCK
		if key == 0 {
			break
		}
	}
	return 0, ErrUnavailable
}

func NewProcessSampler(pid int) (*ProcessSampler, error) {
	if pid < 1 {
		return nil, ErrUnavailable
	}
	ticks, err := clockTicks()
	if err != nil {
		return nil, err
	}
	boot, err := readProc("/proc/sys/kernel/random/boot_id")
	if err != nil || strings.TrimSpace(string(boot)) == "" {
		return nil, ErrUnavailable
	}
	return &ProcessSampler{pid: pid, ticks: ticks, boot: strings.TrimSpace(string(boot))}, nil
}

// parseStat handles process names containing spaces and closing parentheses.
func parseStat(b []byte) (user, system, start uint64, err error) {
	end := strings.LastIndexByte(string(b), ')')
	if end < 0 {
		return 0, 0, 0, ErrUnavailable
	}
	fields := strings.Fields(string(b[end+1:]))
	// fields starts at proc stat field 3 (state).
	if len(fields) < 20 {
		return 0, 0, 0, ErrUnavailable
	}
	user, e1 := strconv.ParseUint(fields[11], 10, 64)
	system, e2 := strconv.ParseUint(fields[12], 10, 64)
	start, e3 := strconv.ParseUint(fields[19], 10, 64)
	if e1 != nil || e2 != nil || e3 != nil || start == 0 || math.MaxUint64-user < system {
		return 0, 0, 0, ErrUnavailable
	}
	return user, system, start, nil
}

func procFields(b []byte) map[string]uint64 {
	out := make(map[string]uint64)
	for _, line := range strings.Split(string(b), "\n") {
		name, value, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		fields := strings.Fields(value)
		if len(fields) == 0 {
			continue
		}
		n, err := strconv.ParseUint(fields[0], 10, 64)
		if err == nil {
			out[name] = n
		}
	}
	return out
}

// Sample rejects missing counters, process replacement and inaccessible procfs.
func (s *ProcessSampler) Sample() (ProcessSample, error) {
	if s == nil || s.pid < 1 || s.ticks == 0 || s.boot == "" {
		return ProcessSample{}, ErrUnavailable
	}
	root := filepath.Join("/proc", strconv.Itoa(s.pid))
	from := time.Now()
	first, err := readProc(filepath.Join(root, "stat"))
	if err != nil {
		return ProcessSample{}, err
	}
	_, _, start, err := parseStat(first)
	if err != nil {
		return ProcessSample{}, err
	}
	ioData, err := readProc(filepath.Join(root, "io"))
	if err != nil {
		return ProcessSample{}, err
	}
	counters := procFields(ioData)
	read, ok1 := counters["read_bytes"]
	written, ok2 := counters["write_bytes"]
	cancelled, ok3 := counters["cancelled_write_bytes"]
	if !ok1 || !ok2 || !ok3 {
		return ProcessSample{}, ErrUnavailable
	}
	memory, err := readProc(filepath.Join(root, "smaps_rollup"))
	if err != nil {
		return ProcessSample{}, err
	}
	mem := procFields(memory)
	rss, ok := mem["Rss"]
	if !ok || rss > math.MaxUint64/1024 {
		return ProcessSample{}, ErrUnavailable
	}
	last, err := readProc(filepath.Join(root, "stat"))
	if err != nil {
		return ProcessSample{}, err
	}
	user, system, lastStart, err := parseStat(last)
	if err != nil || start != lastStart {
		return ProcessSample{}, ErrUnavailable
	}
	return ProcessSample{Identity: fmt.Sprintf("%s:%d:%d", s.boot, s.pid, start), From: from, To: time.Now(),
		CPUSeconds: float64(user+system) / float64(s.ticks), ResidentBytes: rss * 1024,
		ReadBytes: read, WriteBytes: written, CancelledWriteBytes: cancelled}, nil
}
