//go:build !linux

package metrics

// ProcessSampler requires Linux procfs.
type ProcessSampler struct{}

func NewProcessSampler(int) (*ProcessSampler, error)   { return nil, ErrUnavailable }
func (*ProcessSampler) Sample() (ProcessSample, error) { return ProcessSample{}, ErrUnavailable }
