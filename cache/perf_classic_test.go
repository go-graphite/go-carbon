package cache

import (
	"testing"

	"github.com/go-graphite/go-carbon/points"
)

// spec: After collecting 2 newly cached names, a second collection returns 0 unchanged names.
func TestPerfRecentCacheNames(t *testing.T) {
	cache := New()
	cache.InitCacheScanAdds()
	cache.Add(points.OnePoint("first", 1, 1))
	cache.Add(points.OnePoint("second", 1, 1))
	for collection, want := range []int{2, 0} {
		count := 0
		for _, names := range cache.GetRecentNewMetrics() {
			count += len(names)
		}
		if count != want {
			t.Fatalf("collection %d returned %d names, want %d", collection, count, want)
		}
	}
}

// spec: A read of 1 saved point succeeds before the pending recovery item has been claimed for writeout.
func TestPerfPendingReadBeforeDrain(t *testing.T) {
	cache := New()
	if err := cache.AttachPendingRecovery(pendingFixture(t)); err != nil {
		t.Fatal(err)
	}
	if _, claimed := cache.PopNotConfirmed("metric"); claimed {
		t.Fatal("fixture already queued its pending metric")
	}
	for _, point := range cache.Get("metric") {
		if point.Timestamp == 2 && point.Value == 2 {
			return
		}
	}
	t.Fatal("saved point is not readable before writeout")
}
