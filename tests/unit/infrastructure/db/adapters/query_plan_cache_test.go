//go:build core_test_sources

package adapters

import (
	"fmt"
	"strings"
	"sync"
	"testing"
)

func TestQueryPlanCacheBoundsAndConcurrency(t *testing.T) {
	var cache QueryPlanCache[int]
	for i := 0; i < queryPlanEntries+10; i++ {
		cache.Put(fmt.Sprint(i), i)
	}
	if len(cache.plans) != queryPlanEntries || len(cache.keys) != queryPlanEntries {
		t.Fatal("cache exceeded its entry bound")
	}
	if _, ok := cache.Get("0"); ok {
		t.Fatal("oldest entry was not evicted")
	}
	large := strings.Repeat("x", queryPlanMaxKeyBytes+1)
	cache.Put(large, 1)
	if _, ok := cache.Get(large); ok {
		t.Fatal("oversized key cached")
	}
	var workers sync.WaitGroup
	for i := 0; i < 32; i++ {
		workers.Add(1)
		go func(i int) {
			defer workers.Done()
			for j := 0; j < 100; j++ {
				key := fmt.Sprintf("%d/%d", i, j)
				cache.Put(key, j)
				if value, ok := cache.Get(key); ok && value != j {
					t.Errorf("wrong cached value: %d", value)
				}
			}
		}(i)
	}
	workers.Wait()
}
