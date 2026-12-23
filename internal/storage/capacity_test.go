package storage

import (
	"context"
	"os"
	"runtime"
	"strconv"
	"testing"

	"github.com/kubernetes-sigs/dashboard-metrics-scraper/internal/contract"
)

// Run separately so unrelated test allocations do not distort the heap delta.
func TestRetainedHeap(t *testing.T) {
	if os.Getenv("SCRAPER_MEASURE_HEAP") != "1" {
		t.Skip("set SCRAPER_MEASURE_HEAP=1 for capacity measurement")
	}
	const series = 800
	for _, count := range []int{1, 120} {
		s := open(t, settings(t, "memory"))
		var before, after runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&before)
		for i := 0; i < series; i++ {
			batch := make([]contract.Sample, count)
			uid := strconv.Itoa(i)
			for j := range batch {
				batch[j] = sample(int64(j + 1))
				batch[j].Key.Resource.UID = uid
			}
			must(t, s.Write(context.Background(), batch))
		}
		runtime.GC()
		runtime.ReadMemStats(&after)
		t.Logf("series=%d points/series=%d retained bytes=%d charged bytes=%d", series, count, int64(after.HeapAlloc)-int64(before.HeapAlloc), s.stats.Bytes)
		runtime.KeepAlive(s)
		must(t, s.Close())
	}
}
