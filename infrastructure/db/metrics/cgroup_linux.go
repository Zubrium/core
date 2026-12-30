//go:build linux

package metrics

import (
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

// CgroupSampler reads an explicitly selected cgroup v2 and its descendants.
// The configured device inventory must exactly match io.stat. A sampler never
// follows a replacement cgroup at the same path.
type CgroupSampler struct {
	path, identity string
	devices        map[BlockDevice]struct{}
}

func cgroupIdentity(path, boot string) (string, error) {
	var fs unix.Statfs_t
	var st unix.Stat_t
	if err := unix.Statfs(path, &fs); err != nil || fs.Type != unix.CGROUP2_SUPER_MAGIC {
		return "", ErrUnavailable
	}
	if err := unix.Stat(path, &st); err != nil || st.Ino == 0 {
		return "", ErrUnavailable
	}
	return fmt.Sprintf("%s:%d:%d", boot, st.Dev, st.Ino), nil
}

func NewCgroupSampler(path string, devices []BlockDevice) (*CgroupSampler, error) {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path || len(devices) == 0 || len(devices) > 256 {
		return nil, ErrUnavailable
	}
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil || resolved != path {
		return nil, ErrUnavailable
	}
	boot, err := readProc("/proc/sys/kernel/random/boot_id")
	if err != nil || strings.TrimSpace(string(boot)) == "" {
		return nil, ErrUnavailable
	}
	identity, err := cgroupIdentity(path, strings.TrimSpace(string(boot)))
	if err != nil {
		return nil, err
	}
	s := &CgroupSampler{path: path, identity: identity, devices: make(map[BlockDevice]struct{}, len(devices))}
	for _, device := range devices {
		if _, duplicate := s.devices[device]; duplicate {
			return nil, ErrUnavailable
		}
		s.devices[device] = struct{}{}
	}
	// Reject an incomplete inventory at construction, not only at first use.
	if _, err := s.Sample(); err != nil {
		return nil, err
	}
	return s, nil
}

func parseCgroupCPU(data []byte) (uint64, error) {
	var usage uint64
	found := false
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		fields := strings.Fields(line)
		if len(fields) != 2 {
			return 0, ErrUnavailable
		}
		if fields[0] == "usage_usec" {
			if found {
				return 0, ErrUnavailable
			}
			var err error
			usage, err = strconv.ParseUint(fields[1], 10, 64)
			if err != nil {
				return 0, ErrUnavailable
			}
			found = true
		}
	}
	if !found {
		return 0, ErrUnavailable
	}
	return usage, nil
}

func parseCgroupIO(data []byte, devices map[BlockDevice]struct{}) (map[BlockDevice]IOCounters, error) {
	out := make(map[BlockDevice]IOCounters, len(devices))
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 3 {
			return nil, ErrUnavailable
		}
		major, minor, ok := strings.Cut(fields[0], ":")
		ma, e1 := strconv.ParseUint(major, 10, 32)
		mi, e2 := strconv.ParseUint(minor, 10, 32)
		if !ok || e1 != nil || e2 != nil {
			return nil, ErrUnavailable
		}
		device := BlockDevice{uint32(ma), uint32(mi)}
		if _, known := devices[device]; !known {
			return nil, ErrUnavailable
		}
		if _, duplicate := out[device]; duplicate {
			return nil, ErrUnavailable
		}
		values := make(map[string]uint64, len(fields)-1)
		for _, field := range fields[1:] {
			key, value, ok := strings.Cut(field, "=")
			n, err := strconv.ParseUint(value, 10, 64)
			if !ok || key == "" || err != nil {
				return nil, ErrUnavailable
			}
			if _, duplicate := values[key]; duplicate {
				return nil, ErrUnavailable
			}
			values[key] = n
		}
		r, read := values["rbytes"]
		w, written := values["wbytes"]
		if !read || !written {
			return nil, ErrUnavailable
		}
		out[device] = IOCounters{r, w}
	}
	if len(out) != len(devices) {
		return nil, ErrUnavailable
	}
	return out, nil
}

// Sample fails if any required controller is unavailable or the group changed.
func (s *CgroupSampler) Sample() (CgroupSample, error) {
	if s == nil || s.path == "" || s.identity == "" || len(s.devices) == 0 {
		return CgroupSample{}, ErrUnavailable
	}
	from := time.Now()
	// The boot component is retained in identity; a reboot also ends this process.
	boot, err := readProc("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return CgroupSample{}, err
	}
	identity, err := cgroupIdentity(s.path, strings.TrimSpace(string(boot)))
	if err != nil || identity != s.identity {
		return CgroupSample{}, ErrUnavailable
	}
	cpu, err := readProc(filepath.Join(s.path, "cpu.stat"))
	if err != nil {
		return CgroupSample{}, err
	}
	usage, err := parseCgroupCPU(cpu)
	if err != nil {
		return CgroupSample{}, err
	}
	memory, err := readProc(filepath.Join(s.path, "memory.current"))
	if err != nil {
		return CgroupSample{}, err
	}
	bytes, err := strconv.ParseUint(strings.TrimSpace(string(memory)), 10, 64)
	if err != nil {
		return CgroupSample{}, ErrUnavailable
	}
	ioData, err := readProc(filepath.Join(s.path, "io.stat"))
	if err != nil {
		return CgroupSample{}, err
	}
	counters, err := parseCgroupIO(ioData, s.devices)
	if err != nil {
		return CgroupSample{}, err
	}
	after, err := cgroupIdentity(s.path, strings.TrimSpace(string(boot)))
	if err != nil || after != identity {
		return CgroupSample{}, ErrUnavailable
	}
	return CgroupSample{Identity: identity, From: from, To: time.Now(), CPUUsec: usage, MemoryBytes: bytes, IO: counters}, nil
}
