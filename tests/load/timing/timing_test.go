//go:build core_load_harness && core_test_sources

package timing

import (
	"sync"
	"testing"
	"time"
)

func TestStrictThresholdsUnderConcurrency(t *testing.T) {
	var timer Timer
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for _, ms := range []time.Duration{10, 100, 250, 251} {
				timer.record(ms * time.Millisecond)
			}
		}()
	}
	wg.Wait()
	if timer.count.Load() != 400 || timer.total.Load() != 61100000000 || timer.max.Load() != 251000000 || timer.slow.Load() != 300 || timer.high.Load() != 200 || timer.tail.Load() != 100 {
		t.Fatal("lost observation or incorrect threshold")
	}
}
