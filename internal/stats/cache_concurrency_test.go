package stats_test

import (
	"fmt"
	"sync"
	"testing"

	"github.com/convin/webhook-ingest/internal/stats"
)

// TestCacheRecordIsSafeUnderConcurrency fails (racy map write / lost updates)
// before Record is guarded by the cache mutex. Run with -race to see the
// unsynchronised map access directly.
func TestCacheRecordIsSafeUnderConcurrency(t *testing.T) {
	c := stats.NewCache()

	const goroutines, perGoroutine = 16, 100

	var wg sync.WaitGroup
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < perGoroutine; j++ {
				// A shared key exercises the counter increment; a per-worker
				// key exercises the map insert. Both are unsafe without a lock.
				c.Record("acc_concurrent", 1)
				c.Record(fmt.Sprintf("acc_worker_%d_%d", i, j), 1)
			}
		}(i)
	}
	wg.Wait()

	want := int64(goroutines * perGoroutine)
	got := c.Get("acc_concurrent")
	if got.CallCount != want || got.TotalDurationSec != want {
		t.Fatalf("got %+v, want CallCount=%d TotalDurationSec=%d", got, want, want)
	}
}
