package stats_test

import (
	"sync"
	"testing"

	"github.com/convin/webhook-ingest/internal/stats"
)

func TestCacheRecordAccumulates(t *testing.T) {
	c := stats.NewCache()

	c.Record("acc_1", 30)
	c.Record("acc_1", 12)
	c.Record("acc_2", 5)

	got := c.Get("acc_1")
	if got.CallCount != 2 || got.TotalDurationSec != 42 {
		t.Fatalf("acc_1: got %+v, want CallCount=2 TotalDurationSec=42", got)
	}

	other := c.Get("acc_2")
	if other.CallCount != 1 || other.TotalDurationSec != 5 {
		t.Fatalf("acc_2: got %+v, want CallCount=1 TotalDurationSec=5", other)
	}
}

func TestCacheGetUnknownAccountIsZero(t *testing.T) {
	c := stats.NewCache()
	if got := c.Get("nobody"); got.CallCount != 0 || got.TotalDurationSec != 0 {
		t.Fatalf("got %+v, want zero value", got)
	}
}

// TestCacheRecordConcurrentSafe verifies that Cache.Record does not race when
// called from many goroutines.  Run with `go test -race` to catch the bug
// that existed before the mu.Lock fix.
func TestCacheRecordConcurrentSafe(t *testing.T) {
	c := stats.NewCache()

	const goroutines = 50
	const calls = 100

	var wg sync.WaitGroup
	wg.Add(goroutines)
	for i := 0; i < goroutines; i++ {
		go func() {
			defer wg.Done()
			for j := 0; j < calls; j++ {
				c.Record("acc_race", 1)
			}
		}()
	}
	wg.Wait()

	got := c.Get("acc_race")
	want := int64(goroutines * calls)
	if got.CallCount != want {
		t.Fatalf("CallCount = %d, want %d", got.CallCount, want)
	}
	if got.TotalDurationSec != want {
		t.Fatalf("TotalDurationSec = %d, want %d", got.TotalDurationSec, want)
	}
}
