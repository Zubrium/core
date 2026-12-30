//go:build !linux

package metrics

// CgroupSampler requires Linux cgroup v2.
type CgroupSampler struct{}

func NewCgroupSampler(string, []BlockDevice) (*CgroupSampler, error) { return nil, ErrUnavailable }
func (*CgroupSampler) Sample() (CgroupSample, error)                 { return CgroupSample{}, ErrUnavailable }
