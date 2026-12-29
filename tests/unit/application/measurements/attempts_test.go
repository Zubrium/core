//go:build core_test_sources

package measurements

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/Zubrium/core/v3/application/balancing"
	"github.com/Zubrium/core/v3/application/routing"
)

func TestAttemptRecorderWindowsAndBounds(t *testing.T) {
	r, err := NewAttemptRecorder(time.Second, 3, 1)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(100, 100)
	r.now = func() time.Time { return now }
	if err = r.Start(); err != nil {
		t.Fatal(err)
	}
	a := routing.Attempt{Module: "m", Namespace: "n", Shard: "one", Generation: 1, PartitionKnown: true, Elapsed: time.Millisecond}
	r.ObserveAttempt(a)
	if _, err = r.Read(time.Unix(100, 0), time.Unix(101, 0)); !errors.Is(err, ErrIncomplete) {
		t.Fatal("partial starting bucket accepted")
	}
	now = time.Unix(101, 0)
	r.ObserveAttempt(a)
	r.ObserveAttempt(a)
	now = time.Unix(102, 0)
	result, err := r.Read(time.Unix(101, 0), now)
	if err != nil || len(result) != 1 {
		t.Fatalf("read %v %v", result, err)
	}
	for key, value := range result {
		if value.Count != 2 || value.Elapsed != 2*time.Millisecond || !key.PartitionKnown {
			t.Fatal(value)
		}
		delete(result, key)
	}
	result, err = r.Read(time.Unix(101, 0), now)
	if err != nil || len(result) != 1 {
		t.Fatal("read exposed internal storage")
	}
	r.ObserveAttempt(a)
	a.PartitionKnown = false
	r.ObserveAttempt(a)
	now = time.Unix(103, 0)
	if _, err = r.Read(time.Unix(102, 0), now); !errors.Is(err, ErrIncomplete) {
		t.Fatal("overflow accepted")
	}
	r.Stop()
	if _, err = r.Read(time.Unix(103, 0), time.Unix(104, 0)); !errors.Is(err, ErrIncomplete) {
		t.Fatal("stopped window accepted")
	}
}

func TestAttemptRecorderRejectsClockRollback(t *testing.T) {
	r, _ := NewAttemptRecorder(time.Second, 3, 2)
	now := time.Unix(100, 0)
	r.now = func() time.Time { return now }
	if err := r.Start(); err != nil {
		t.Fatal(err)
	}
	now = time.Unix(99, 0)
	r.ObserveAttempt(routing.Attempt{Module: "m", Namespace: "n", Shard: "s", Generation: 1})
	now = time.Unix(102, 0)
	if _, err := r.Read(time.Unix(100, 0), now); !errors.Is(err, ErrIncomplete) {
		t.Fatal("clock rollback accepted")
	}
}

func TestAttemptRecorderConcurrentAndRollover(t *testing.T) {
	r, _ := NewAttemptRecorder(time.Second, 2, 4)
	now := time.Unix(100, 0)
	r.now = func() time.Time { return now }
	if err := r.Start(); err != nil {
		t.Fatal(err)
	}
	a := routing.Attempt{Module: "m", Namespace: "n", Shard: "s", Generation: 1, PartitionKnown: true, Elapsed: time.Microsecond}
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				r.ObserveAttempt(a)
			}
		}()
	}
	wg.Wait()
	now = time.Unix(101, 0)
	values, err := r.Read(time.Unix(100, 0), now)
	if err != nil || len(values) != 1 {
		t.Fatalf("values=%v error=%v", values, err)
	}
	for _, value := range values {
		if value.Count != 2000 || value.Elapsed != 2*time.Millisecond {
			t.Fatal(value)
		}
	}
	now = time.Unix(102, 0)
	r.ObserveAttempt(a)
	now = time.Unix(103, 0)
	if _, err = r.Read(time.Unix(100, 0), time.Unix(101, 0)); !errors.Is(err, ErrIncomplete) {
		t.Fatal("overwritten bucket accepted")
	}
}

func BenchmarkAttemptRecorderParallel(b *testing.B) {
	r, err := NewAttemptRecorder(time.Second, 4, 1024)
	if err != nil {
		b.Fatal(err)
	}
	if err = r.Start(); err != nil {
		b.Fatal(err)
	}
	defer r.Stop()
	a := routing.Attempt{Module: "m", Namespace: "n", Shard: "s", Generation: 1, PartitionKnown: true, Elapsed: time.Microsecond}
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			r.ObserveAttempt(a)
		}
	})
}

func TestProjectActivityRequiresExactPartitionAttribution(t *testing.T) {
	r, _ := NewAttemptRecorder(time.Second, 4, 10)
	now := time.Unix(100, 0)
	r.now = func() time.Time { return now }
	if err := r.Start(); err != nil {
		t.Fatal(err)
	}
	a := routing.Attempt{Module: "m", Namespace: "n", Shard: "s", Generation: 2, Partition: 3, PartitionKnown: true, Elapsed: 250 * time.Millisecond}
	r.ObserveAttempt(a)
	r.ObserveAttempt(a)
	now = time.Unix(101, 0)
	projection, err := r.ProjectActivity(time.Unix(100, 0), now)
	if err != nil {
		t.Fatal(err)
	}
	key := Partition{Module: "m", Namespace: "n", Shard: "s", ID: 3, Generation: 2}
	if projection.Partitions[key][balancing.Requests] != 2 || projection.Shards["s"][balancing.Latency] != .5 || ActivityMetrics == balancing.AllMetrics {
		t.Fatal(projection)
	}
	a.PartitionKnown = false
	r.ObserveAttempt(a)
	now = time.Unix(102, 0)
	if _, err = r.ProjectActivity(time.Unix(101, 0), now); !errors.Is(err, ErrIncomplete) {
		t.Fatal("unattributed call accepted")
	}
}
